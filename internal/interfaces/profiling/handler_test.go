package profiling

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"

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
			difftest.Assert(t, tt.path, tt.want, statusOf(t, newHandler(), tt.method, tt.path))
		})
	}
}

func statusOf(t *testing.T, handler http.Handler, method, path string) int {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), method, path, http.NoBody))
	return recorder.Code
}

func TestAProfileIsServedAfterAnotherEnded(t *testing.T) {
	handler := newHandler()

	first := statusOf(t, handler, http.MethodGet, heapProfile)
	second := statusOf(t, handler, http.MethodGet, heapProfile)

	difftest.Assert(t, "one after the other", []int{http.StatusOK, http.StatusOK}, []int{first, second})
}

func TestACloseGivesUpOnAProfileThatOutlivesItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ended := make(chan struct{})
		handler := newHandler()
		handler.next = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			<-ended
		})
		go statusOf(t, handler, http.MethodGet, heapProfile)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), stopGrace)
		defer cancel()

		err := handler.close(ctx)

		close(ended)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("close = %v, want %v", err, context.DeadlineExceeded)
		}
	})
}
