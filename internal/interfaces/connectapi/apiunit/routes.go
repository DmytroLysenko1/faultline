package apiunit

import (
	"net/http"

	"go.opentelemetry.io/otel/trace"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

const (
	healthPattern = "GET /healthz"
	readyPattern  = "GET /readyz"
)

type MuxRoutes func(tracer trace.TracerProvider) (*http.ServeMux, error)

type alive struct{}

func (alive) Ready() bool {
	return true
}

type readyFunc func() bool

func (f readyFunc) Ready() bool {
	return f()
}

func WithProbes(ready func() bool, build MuxRoutes) Routes {
	return func(tracer trace.TracerProvider) (http.Handler, error) {
		mux, err := build(tracer)
		if err != nil {
			return nil, err
		}
		mux.Handle(healthPattern, connectapi.Health(alive{}))
		mux.Handle(readyPattern, connectapi.Health(readyFunc(ready)))
		return mux, nil
	}
}

func NoRoutes(trace.TracerProvider) (*http.ServeMux, error) {
	return http.NewServeMux(), nil
}
