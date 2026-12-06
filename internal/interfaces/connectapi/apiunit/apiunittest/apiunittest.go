package apiunittest

import (
	"net/http"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const HealthPath = "/healthz"

type NoopTracer struct{}

func (NoopTracer) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

func HealthRoutes(trace.TracerProvider) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(HealthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}
