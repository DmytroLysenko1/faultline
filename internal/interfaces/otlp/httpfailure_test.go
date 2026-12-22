package otlp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

type refusalAnswer struct {
	Status        int
	Code          codes.Code
	ContentType   string
	ContentLength string
	RetryAfter    string
	Allow         string
	Connection    string
}

func refusalAnswerOf(t *testing.T, recorder *httptest.ResponseRecorder) refusalAnswer {
	t.Helper()
	decoded := &statuspb.Status{}
	if err := proto.Unmarshal(recorder.Body.Bytes(), decoded); err != nil {
		t.Fatalf("decode the refusal body: %v", err)
	}
	header := recorder.Result().Header
	return refusalAnswer{
		Status:        recorder.Code,
		Code:          codes.Code(decoded.GetCode()),
		ContentType:   header.Get("Content-Type"),
		ContentLength: header.Get("Content-Length"),
		RetryAfter:    header.Get("Retry-After"),
		Allow:         header.Get("Allow"),
		Connection:    header.Get("Connection"),
	}
}

func refusedExchange(t *testing.T, body io.Reader) (httpExchange, *httptest.ResponseRecorder) {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, body)
	return newHTTPExchange(t.Context(), recorder, request, newEvents(testOptions())), recorder
}

func noDiscard() error {
	return nil
}

func lengthOf(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	return fmt.Sprint(recorder.Body.Len())
}

func TestHTTPRefusalsAnswerWithTheirRule(t *testing.T) {
	tests := []struct {
		name string
		args error
		want refusalAnswer
	}{
		{
			name: "path not found",
			args: errPathNotFound,
			want: refusalAnswer{
				Status: http.StatusNotFound,
				Code:   codes.NotFound,
			},
		},
		{
			name: "method not allowed",
			args: errMethodNotAllowed,
			want: refusalAnswer{
				Status: http.StatusMethodNotAllowed,
				Code:   codes.Unimplemented,
				Allow:  http.MethodPost,
			},
		},
		{
			name: "unsupported media type",
			args: errUnsupportedMediaType,
			want: refusalAnswer{
				Status: http.StatusUnsupportedMediaType,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "unsupported encoding",
			args: errUnsupportedEncoding,
			want: refusalAnswer{
				Status: http.StatusUnsupportedMediaType,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "body too large",
			args: errBodyTooLarge,
			want: refusalAnswer{
				Status: http.StatusRequestEntityTooLarge,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "bad gzip",
			args: errBadGzip,
			want: refusalAnswer{
				Status: http.StatusBadRequest,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "body interrupted",
			args: errBodyInterrupted,
			want: refusalAnswer{
				Status: http.StatusBadRequest,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "decoded request too heavy",
			args: decodelimit.ErrTooHeavy,
			want: refusalAnswer{
				Status: http.StatusBadRequest,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "decoded request too deep",
			args: decodelimit.ErrTooDeep,
			want: refusalAnswer{
				Status: http.StatusBadRequest,
				Code:   codes.InvalidArgument,
			},
		},
		{
			name: "malformed request",
			args: decodelimit.ErrMalformed,
			want: refusalAnswer{
				Status: http.StatusBadRequest,
				Code:   codes.InvalidArgument,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failure, matched := httpFailureOf(fmt.Errorf("wrapped: %w", tt.args))
			if !matched {
				t.Fatalf("no HTTP rule for %v", tt.args)
			}
			exchange, recorder := refusedExchange(t, http.NoBody)
			exchange.respondRefused(t.Context(), failure, noDiscard)
			tt.want.ContentType = "application/x-protobuf"
			tt.want.ContentLength = lengthOf(t, recorder)
			if diff := cmp.Diff(tt.want, refusalAnswerOf(t, recorder)); diff != "" {
				t.Errorf("answer mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPFailuresWithoutAnHTTPRuleAreNotMatched(t *testing.T) {
	if _, matched := httpFailureOf(errors.New("an export failure")); matched {
		t.Errorf("an export failure matched an HTTP rule, want it left to the shared failure path")
	}
}

func TestHTTPTooManyRequestsDrainsTheBody(t *testing.T) {
	sent := &countingReader{
		reader: bytes.NewReader(make([]byte, discardedBodyBytes)),
	}
	exchange, recorder := refusedExchange(t, sent)
	body := bodyOf(bodySource{
		writer:   recorder,
		request:  exchange.request,
		encoding: identityEncoding,
		events:   exchange.events,
		abort:    func() {},
	})
	exchange.respondRefused(t.Context(), statusFailure(shareStatus()), body.discard)
	want := refusalAnswer{
		Status:        http.StatusTooManyRequests,
		Code:          codes.ResourceExhausted,
		ContentType:   "application/x-protobuf",
		ContentLength: lengthOf(t, recorder),
		RetryAfter:    "1",
	}
	if diff := cmp.Diff(want, refusalAnswerOf(t, recorder)); diff != "" {
		t.Errorf("answer mismatch (-want +got):\n%s", diff)
	}
	if read := sent.read.Load(); read != discardedBodyBytes {
		t.Errorf("drained %d body bytes, want %d", read, discardedBodyBytes)
	}
}

func TestARefusalBeforeTheTokenOrOneWorthARetryLeavesTheBodyUnread(t *testing.T) {
	tests := []struct {
		name string
		args httpFailure
		want int
	}{
		{
			name: "path not found",
			args: ruleOf(errPathNotFound),
			want: http.StatusNotFound,
		},
		{
			name: "method not allowed",
			args: ruleOf(errMethodNotAllowed),
			want: http.StatusMethodNotAllowed,
		},
		{
			name: "body interrupted",
			args: ruleOf(errBodyInterrupted),
			want: http.StatusBadRequest,
		},
		{
			name: "unauthenticated",
			args: statusFailure(status.New(codes.Unauthenticated, "")),
			want: http.StatusUnauthorized,
		},
		{
			name: "unavailable",
			args: statusFailure(status.New(codes.Unavailable, "")),
			want: http.StatusServiceUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			discarded := false
			exchange, recorder := refusedExchange(t, http.NoBody)
			exchange.respondRefused(t.Context(), tt.args, func() error {
				discarded = true
				return nil
			})
			if discarded || recorder.Code != tt.want {
				t.Errorf("status %d, body drained: %t, want %d with the body unread", recorder.Code, discarded, tt.want)
			}
		})
	}
}

func ruleOf(target error) httpFailure {
	failure, _ := httpFailureOf(target)
	return failure
}

type stalledBody struct {
	released chan struct{}
}

func (s stalledBody) Read([]byte) (int, error) {
	<-s.released
	return 0, errClientGone
}

func TestHTTPTooManyRequestsStopsDrainingAStalledBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		stalled := stalledBody{
			released: make(chan struct{}),
		}
		recorder := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, stalled)
		shared := newEvents(DefaultOptions(logtest.Logger(logs), testOptions().Clock))
		exchange := newHTTPExchange(t.Context(), recorder, request, shared)
		body := bodyOf(bodySource{
			writer:   recorder,
			request:  exchange.request,
			encoding: identityEncoding,
			events:   exchange.events,
			abort: func() {
				close(stalled.released)
			},
		})
		started := time.Now()
		exchange.respondRefused(t.Context(), statusFailure(shareStatus()), body.discard)
		if waited := time.Since(started); waited != SlotHoldLimit {
			t.Errorf("drained for %v, want the hold limit %v", waited, SlotHoldLimit)
		}
		if recorder.Code != http.StatusTooManyRequests {
			t.Errorf("status %d, want 429", recorder.Code)
		}
	})
}

type stalledWriter struct {
	header   http.Header
	deadline chan time.Time
}

func (s *stalledWriter) Header() http.Header {
	return s.header
}

func (s *stalledWriter) WriteHeader(int) {}

func (s *stalledWriter) Write([]byte) (int, error) {
	<-s.deadline
	return 0, errClientGone
}

func (s *stalledWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		s.deadline <- deadline
	}
	return nil
}

func TestHTTPResponseToAReaderThatStallsIsAborted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writer := &stalledWriter{
			header:   http.Header{},
			deadline: make(chan time.Time, 1),
		}
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, http.NoBody)
		exchange := newHTTPExchange(t.Context(), writer, request, newEvents(testOptions()))
		failure, _ := httpFailureOf(errPathNotFound)
		started := time.Now()
		recovered := recoveredFrom(func() {
			exchange.respondRefused(t.Context(), failure, noDiscard)
		})
		if !isAbort(recovered) {
			t.Fatalf("respond ended with %v, want http.ErrAbortHandler", recovered)
		}
		if waited := time.Since(started); waited != ConnectionTimeout {
			t.Errorf("aborted after %v, want the connection timeout %v", waited, ConnectionTimeout)
		}
	})
}
