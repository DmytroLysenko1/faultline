package apiunit

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestARoleWithoutRoutesServesOnlyItsProbes(t *testing.T) {
	type args struct {
		ready bool
		path  string
	}
	tests := []struct {
		name string
		args args
		want int
	}{
		{
			name: "health",
			args: args{
				path: apiunittest.HealthPath,
			},
			want: http.StatusOK,
		},
		{
			name: "ready",
			args: args{
				ready: true,
				path:  readyPath,
			},
			want: http.StatusOK,
		},
		{
			name: "not ready",
			args: args{
				path: readyPath,
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name: "any other path",
			args: args{
				ready: true,
				path:  "/faultline.v1.GraphService/GetGraph",
			},
			want: http.StatusNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready := func() bool {
				return tt.args.ready
			}
			handler, err := WithProbes(ready, NoRoutes)(&connectapi.Options{})
			if err != nil {
				t.Fatalf("routes: %v", err)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.args.path, http.NoBody))
			difftest.Assert(t, "status", tt.want, recorder.Code)
		})
	}
}
