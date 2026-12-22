package otlp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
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
	decoded := &status.Status{}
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
	return httpExchange{
		writer:  recorder,
		request: httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, body),
		events:  newEvents(testOptions()),
	}, recorder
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

func TestHTTPRefusalsBesides429LeaveTheBodyUnread(t *testing.T) {
	discarded := false
	exchange, _ := refusedExchange(t, http.NoBody)
	failure, _ := httpFailureOf(errUnsupportedMediaType)
	exchange.respondRefused(t.Context(), failure, func() error {
		discarded = true
		return nil
	})
	if discarded {
		t.Errorf("a 415 drained the body, want only 429 to drain it")
	}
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
	s.deadline <- deadline
	return nil
}

func TestHTTPResponseToAReaderThatStallsIsAborted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writer := &stalledWriter{
			header:   http.Header{},
			deadline: make(chan time.Time, 1),
		}
		exchange := httpExchange{
			writer:  writer,
			request: httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, http.NoBody),
			events:  newEvents(testOptions()),
		}
		failure, _ := httpFailureOf(errPathNotFound)
		started := time.Now()
		recovered := respondRecovering(t.Context(), exchange, failure)
		if !errors.Is(recovered, http.ErrAbortHandler) {
			t.Fatalf("respond ended with %v, want http.ErrAbortHandler", recovered)
		}
		if waited := time.Since(started); waited != ConnectionTimeout {
			t.Errorf("aborted after %v, want the connection timeout %v", waited, ConnectionTimeout)
		}
	})
}

func respondRecovering(ctx context.Context, exchange httpExchange, failure httpFailure) (recovered error) {
	defer func() {
		caught, isError := recover().(error)
		if isError {
			recovered = caught
		}
	}()
	exchange.respondRefused(ctx, failure, noDiscard)
	return nil
}
