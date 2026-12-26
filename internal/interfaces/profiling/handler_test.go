package profiling

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestOnlyTheProfilesAreServed(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		want   int
	}{
		{
			name:   "the index",
			method: http.MethodGet,
			path:   "/debug/pprof/",
			want:   http.StatusOK,
		},
		{
			name:   "the heap",
			method: http.MethodGet,
			path:   "/debug/pprof/heap",
			want:   http.StatusOK,
		},
		{
			name:   "the goroutines",
			method: http.MethodGet,
			path:   "/debug/pprof/goroutine?debug=2",
			want:   http.StatusOK,
		},
		{
			name:   "a trace",
			method: http.MethodGet,
			path:   "/debug/pprof/trace?seconds=0.001",
			want:   http.StatusOK,
		},
		{
			name:   "the command line",
			method: http.MethodGet,
			path:   "/debug/pprof/cmdline",
			want:   http.StatusNotFound,
		},
		{
			name:   "the symbol table",
			method: http.MethodGet,
			path:   "/debug/pprof/symbol",
			want:   http.StatusNotFound,
		},
		{
			name:   "outside the profiles",
			method: http.MethodGet,
			path:   "/",
			want:   http.StatusNotFound,
		},
		{
			name:   "a write",
			method: http.MethodPost,
			path:   "/debug/pprof/heap",
			want:   http.StatusMethodNotAllowed,
		},
		{
			name:   "a heap difference over a negative time",
			method: http.MethodGet,
			path:   "/debug/pprof/heap?seconds=-1",
			want:   http.StatusBadRequest,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, tt.path, tt.want, ask(t, newHandler(clock.System{}), tt.method, tt.path, http.NoBody).Status)
		})
	}
}

type reply struct {
	Status int
	Text   string
}

func ask(t *testing.T, handler http.Handler, method, path string, body io.Reader) reply {
	t.Helper()
	recorder := newDeadlineRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), method, path, body))
	return reply{
		Status: recorder.Code,
		Text:   recorder.Body.String(),
	}
}

func handlerOver(next http.HandlerFunc) *oneAtATime {
	handler := newHandler(clock.System{})
	handler.next = next
	return handler
}

func servesNothing(http.ResponseWriter, *http.Request) {}

func TestSecondsOutOfRangeAreRefusedForEveryKind(t *testing.T) {
	refused := reply{
		Status: http.StatusBadRequest,
		Text:   "seconds must be a number above 0 and at most 300\n",
	}
	admitted := reply{
		Status: http.StatusOK,
	}
	tests := []struct {
		name string
		args string
		want reply
	}{
		{
			name: "above the maximum",
			args: "300.5",
			want: refused,
		},
		{
			name: "a hair above the maximum",
			args: "300.00001",
			want: refused,
		},
		{
			name: "more than a duration holds",
			args: "10000000000",
			want: refused,
		},
		{
			name: "more than a number holds",
			args: "1e999",
			want: refused,
		},
		{
			name: "not a number",
			args: "NaN",
			want: refused,
		},
		{
			name: "negative",
			args: "-1",
			want: refused,
		},
		{
			name: "zero",
			args: "0",
			want: refused,
		},
		{
			name: "a word",
			args: "long",
			want: refused,
		},
		{
			name: "the maximum",
			args: "300",
			want: admitted,
		},
		{
			name: "part of a second",
			args: "0.5",
			want: admitted,
		},
	}
	for _, tt := range tests {
		for _, kind := range []string{"profile", "trace", "heap"} {
			t.Run(tt.name+"/"+kind, func(t *testing.T) {
				path := "/debug/pprof/" + kind + "?seconds=" + tt.args

				got := ask(t, handlerOver(servesNothing), http.MethodGet, path, http.NoBody)

				difftest.Assert(t, path, tt.want, got)
			})
		}
	}
}

func TestARequestWithABodyIsRefusedBeforeItTakesTheSlot(t *testing.T) {
	tests := []struct {
		name string
		args io.Reader
	}{
		{
			name: "of a known length",
			args: strings.NewReader("body"),
		},
		{
			name: "of an unknown length",
			args: io.MultiReader(strings.NewReader("body")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := handlerOver(servesNothing)
			difftest.Assert(t, "close", nil, handler.close(t.Context()))

			got := ask(t, handler, http.MethodGet, heapProfile, tt.args)

			difftest.Assert(t, "answer", reply{
				Status: http.StatusBadRequest,
				Text:   "a profile is asked for without a request body\n",
			}, got)
		})
	}
}

func TestEveryKindIsRefusedWhileOneRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ended := make(chan struct{})
		handler := handlerOver(func(http.ResponseWriter, *http.Request) {
			<-ended
		})
		go ask(t, handler, http.MethodGet, longCPUProfile, http.NoBody)
		synctest.Wait()

		for _, kind := range []string{"", "profile", "trace", "heap", "goroutine"} {
			difftest.Assert(t, "answer to "+kind, reply{
				Status: http.StatusServiceUnavailable,
				Text:   "another profile is running\n",
			}, ask(t, handler, http.MethodGet, "/debug/pprof/"+kind, http.NoBody))
		}
		close(ended)
	})
}

func TestAProfileIsServedAfterAnotherEnded(t *testing.T) {
	handler := handlerOver(servesNothing)

	first := ask(t, handler, http.MethodGet, heapProfile, http.NoBody)
	second := ask(t, handler, http.MethodGet, heapProfile, http.NoBody)

	difftest.Assert(t, "one after the other", []int{http.StatusOK, http.StatusOK}, []int{first.Status, second.Status})
}

func TestAProfileIsServedAfterAnotherPanicked(t *testing.T) {
	handler := handlerOver(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	})
	func() {
		defer func() {
			if recovered := recover(); recovered != any(http.ErrAbortHandler) {
				t.Errorf("panic = %v, want %v", recovered, http.ErrAbortHandler)
			}
		}()
		ask(t, handler, http.MethodGet, heapProfile, http.NoBody)
	}()
	handler.next = http.HandlerFunc(servesNothing)

	difftest.Assert(t, "status", http.StatusOK, ask(t, handler, http.MethodGet, heapProfile, http.NoBody).Status)
}

func TestNoProfileIsServedAfterAClose(t *testing.T) {
	handler := handlerOver(servesNothing)

	difftest.Assert(t, "close", nil, handler.close(t.Context()))

	got := ask(t, handler, http.MethodGet, heapProfile, http.NoBody)
	difftest.Assert(t, "status", http.StatusServiceUnavailable, got.Status)
}

func TestACloseGivesUpOnAProfileThatOutlivesItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ended := make(chan struct{})
		handler := handlerOver(func(http.ResponseWriter, *http.Request) {
			<-ended
		})
		go ask(t, handler, http.MethodGet, heapProfile, http.NoBody)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), stopGrace)
		defer cancel()

		err := handler.close(ctx)

		close(ended)
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errStillRunning) {
			t.Errorf("close = %v, want %v and %v", err, errStillRunning, context.DeadlineExceeded)
		}
	})
}
