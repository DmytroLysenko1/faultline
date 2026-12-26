package profiling

import (
	"net/http"
	"net/http/httptest"
	"testing"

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
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, http.NoBody)

			newHandler().ServeHTTP(recorder, request)

			difftest.Assert(t, tt.path, tt.want, recorder.Code)
		})
	}
}
