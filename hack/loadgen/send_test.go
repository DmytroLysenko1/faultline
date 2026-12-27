package main

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

var errAnswer = errors.New("the answer of the test server failed")

func accepted(rejected int64) outcome {
	return outcome{
		accepted: true,
		rejected: rejected,
	}
}

func unanswered(code string, after time.Duration) outcome {
	return outcome{
		code:  code,
		after: after,
	}
}

func refusedForGood(code string) outcome {
	return outcome{
		code:  code,
		final: true,
	}
}

func oneSpan(t *testing.T) []byte {
	t.Helper()
	traces := ptrace.NewTraces()
	traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("one")
	return otlptest.Encode(t, traces)
}

func partly(rejected int64) ptraceotlp.ExportResponse {
	response := ptraceotlp.NewExportResponse()
	response.PartialSuccess().SetRejectedSpans(rejected)
	return response
}

func opened(t *testing.T, o *options) sender {
	t.Helper()
	to, err := newSender(o)
	if err != nil {
		t.Fatalf("newSender: %v", err)
	}
	t.Cleanup(func() {
		if err := to.close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return to
}

func httpSenderTo(t *testing.T, zipped bool, handler http.HandlerFunc) sender {
	t.Helper()
	served := porttest.UnstartedServer(t, handler)
	served.Start()
	return opened(t, &options{
		Protocol: protocolHTTP,
		Address:  strings.TrimPrefix(served.URL, "http://"),
		Token:    testToken,
		Gzip:     zipped,
	})
}

func unzipped(from io.Reader, encoding string) ([]byte, error) {
	if encoding != gzipName {
		return io.ReadAll(from)
	}
	reader, err := gzip.NewReader(from)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

type received struct {
	Path     string
	Token    string
	Type     string
	Encoding string
	Accepts  string
	Body     []byte
}

func TestAnHTTPRequestCarriesTheBodyTheTokenAndItsForm(t *testing.T) {
	body := oneSpan(t)
	for name, encoding := range map[string]string{
		"gzip":  gzipName,
		"plain": "",
	} {
		t.Run(name, func(t *testing.T) {
			var got []received
			to := httpSenderTo(t, encoding == gzipName, func(_ http.ResponseWriter, request *http.Request) {
				read, err := unzipped(request.Body, request.Header.Get("Content-Encoding"))
				if err != nil {
					t.Errorf("read the request: %v", err)
				}
				got = append(got, received{
					Path:     request.URL.Path,
					Token:    request.Header.Get("Authorization"),
					Type:     request.Header.Get("Content-Type"),
					Encoding: request.Header.Get("Content-Encoding"),
					Accepts:  request.Header.Get("Accept-Encoding"),
					Body:     read,
				})
			})
			want := received{
				Path:     "/v1/traces",
				Token:    "Bearer the-token",
				Type:     "application/x-protobuf",
				Encoding: encoding,
				Body:     body,
			}
			for range 2 {
				if answered := to.send(t.Context(), body); !answered.accepted {
					t.Fatalf("outcome = %+v, want accepted", answered)
				}
			}
			if diff := cmp.Diff([]received{want, want}, got); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPAnswersAreReadAsTheProtocolSays(t *testing.T) {
	answer, err := partly(3).MarshalProto()
	if err != nil {
		t.Fatalf("MarshalProto: %v", err)
	}
	tests := []struct {
		name    string
		status  int
		headers map[string]string
		payload []byte
		want    outcome
	}{
		{
			name:   "accepted",
			status: http.StatusOK,
			want:   accepted(0),
		},
		{
			name:    "accepted in part",
			status:  http.StatusOK,
			payload: answer,
			want:    accepted(3),
		},
		{
			name:    "an answer that cannot be read",
			status:  http.StatusOK,
			payload: []byte{0xff},
			want:    refusedForGood("undecodable answer"),
		},
		{
			name:   "too many requests",
			status: http.StatusTooManyRequests,
			headers: map[string]string{
				"Retry-After": "7",
			},
			want: unanswered("429", 7*time.Second),
		},
		{
			name:   "a delay that is a date",
			status: http.StatusTooManyRequests,
			headers: map[string]string{
				"Retry-After": "Sun, 27 Dec 2026 10:00:00 GMT",
			},
			want: unanswered("429", 0),
		},
		{
			name:   "a delay that is no number of seconds",
			status: http.StatusTooManyRequests,
			headers: map[string]string{
				"Retry-After": "99999999999999999999",
			},
			want: unanswered("429", 0),
		},
		{
			name:   "an answer cut in the middle",
			status: http.StatusOK,
			headers: map[string]string{
				"Content-Length": "9",
			},
			want: unanswered("no answer", 0),
		},
		{
			name:   "unavailable",
			status: http.StatusServiceUnavailable,
			want:   unanswered("503", 0),
		},
		{
			name:   "a bad gateway",
			status: http.StatusBadGateway,
			want:   unanswered("502", 0),
		},
		{
			name:   "a gateway timeout",
			status: http.StatusGatewayTimeout,
			want:   unanswered("504", 0),
		},
		{
			name:   "a wrong token",
			status: http.StatusUnauthorized,
			want:   refusedForGood("401"),
		},
		{
			name:   "a redirect",
			status: http.StatusFound,
			headers: map[string]string{
				"Location": "/elsewhere",
			},
			want: refusedForGood("302"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			to := httpSenderTo(t, false, func(response http.ResponseWriter, request *http.Request) {
				requests++
				if request.URL.Path != tracesPath {
					return
				}
				for name, value := range tc.headers {
					response.Header().Set(name, value)
				}
				response.WriteHeader(tc.status)
				if _, err := response.Write(tc.payload); err != nil {
					t.Error(errors.Join(errAnswer, err))
				}
			})
			if got := to.send(t.Context(), oneSpan(t)); got != tc.want {
				t.Errorf("outcome = %+v, want %+v", got, tc.want)
			}
			if requests != 1 {
				t.Errorf("the server saw %d requests, want 1", requests)
			}
		})
	}
}

func TestASecondCloseIsReported(t *testing.T) {
	to, err := newSender(&options{
		Protocol: protocolGRPC,
		Address:  porttest.Refused,
	})
	if err != nil {
		t.Fatalf("newSender: %v", err)
	}
	if first, second := to.close(), to.close(); first != nil || second == nil {
		t.Errorf("close = %v, then %v, want nil, then an error", first, second)
	}
}

func TestAClosedPortIsAnUnknownOutcome(t *testing.T) {
	wanted := map[string]outcome{
		protocolHTTP: unanswered("no answer", 0),
		protocolGRPC: unanswered("Unavailable", 0),
	}
	for protocol, want := range wanted {
		t.Run(protocol, func(t *testing.T) {
			to := opened(t, &options{
				Protocol: protocol,
				Address:  porttest.Refused,
			})
			if got := to.send(t.Context(), oneSpan(t)); got != want {
				t.Errorf("outcome = %+v, want %+v", got, want)
			}
		})
	}
}

type answering struct {
	ptraceotlp.UnimplementedGRPCServer
	export func(ctx context.Context, request ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error)
}

func (a *answering) Export(ctx context.Context, request ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	return a.export(ctx, request)
}

func grpcSenderTo(t *testing.T, zipped bool, server *answering) sender {
	t.Helper()
	listener := porttest.Listen(t)
	served := grpc.NewServer()
	ptraceotlp.RegisterGRPCServer(served, server)
	stopped := make(chan error, 1)
	go func() {
		stopped <- served.Serve(listener)
	}()
	t.Cleanup(func() {
		served.Stop()
		if err := <-stopped; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	return opened(t, &options{
		Protocol: protocolGRPC,
		Address:  listener.Addr().String(),
		Token:    testToken,
		Gzip:     zipped,
	})
}

func TestAGRPCRequestCarriesTheBodyTheTokenAndItsForm(t *testing.T) {
	body := oneSpan(t)
	for name, zipped := range map[string]bool{
		"gzip":  true,
		"plain": false,
	} {
		t.Run(name, func(t *testing.T) {
			var got received
			to := grpcSenderTo(t, zipped, &answering{
				export: func(ctx context.Context, request ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
					headers, _ := metadata.FromIncomingContext(ctx)
					got.Token = strings.Join(headers.Get(authorization), " ")
					got.Encoding = grpc.ServerTransportStreamFromContext(ctx).(interface{ RecvCompress() string }).RecvCompress()
					encoded, err := request.MarshalProto()
					got.Body = encoded
					return partly(2), err
				},
			})
			if answered, want := to.send(t.Context(), body), accepted(2); answered != want {
				t.Fatalf("outcome = %+v, want %+v", answered, want)
			}
			want := received{
				Token: "Bearer the-token",
				Body:  body,
			}
			if zipped {
				want.Encoding = gzipName
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("request (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGRPCAnswersAreReadAsTheProtocolSays(t *testing.T) {
	refusal := func(code codes.Code, after time.Duration) error {
		refused := status.New(code, "refused by the test")
		if after == 0 {
			return refused.Err()
		}
		detailed, err := refused.WithDetails(&errdetails.RetryInfo{
			RetryDelay: durationpb.New(after),
		})
		if err != nil {
			t.Fatalf("WithDetails: %v", err)
		}
		return detailed.Err()
	}
	tests := []struct {
		name string
		err  error
		want outcome
	}{
		{
			name: "unavailable with a delay",
			err:  refusal(codes.Unavailable, 2*time.Second),
			want: unanswered("Unavailable", 2*time.Second),
		},
		{
			name: "full with a delay",
			err:  refusal(codes.ResourceExhausted, time.Second),
			want: unanswered("ResourceExhausted", time.Second),
		},
		{
			name: "full without a delay",
			err:  refusal(codes.ResourceExhausted, 0),
			want: refusedForGood("ResourceExhausted"),
		},
		{
			name: "the deadline passed",
			err:  refusal(codes.DeadlineExceeded, 0),
			want: unanswered("DeadlineExceeded", 0),
		},
		{
			name: "cancelled",
			err:  refusal(codes.Canceled, 0),
			want: unanswered("Canceled", 0),
		},
		{
			name: "aborted",
			err:  refusal(codes.Aborted, 0),
			want: unanswered("Aborted", 0),
		},
		{
			name: "out of range",
			err:  refusal(codes.OutOfRange, 0),
			want: unanswered("OutOfRange", 0),
		},
		{
			name: "data loss",
			err:  refusal(codes.DataLoss, 0),
			want: unanswered("DataLoss", 0),
		},
		{
			name: "an internal error",
			err:  refusal(codes.Internal, 0),
			want: refusedForGood("Internal"),
		},
		{
			name: "a wrong token",
			err:  refusal(codes.Unauthenticated, 0),
			want: refusedForGood("Unauthenticated"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			to := grpcSenderTo(t, false, &answering{
				export: func(context.Context, ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
					return ptraceotlp.NewExportResponse(), tc.err
				},
			})
			if got := to.send(t.Context(), oneSpan(t)); got != tc.want {
				t.Errorf("outcome = %+v, want %+v", got, tc.want)
			}
		})
	}
}
