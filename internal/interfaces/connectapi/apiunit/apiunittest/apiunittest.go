package apiunittest

import (
	"net/http"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

const HealthPath = "/healthz"

type NoopTracer struct{}

func (NoopTracer) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

func HealthRoutes(*connectapi.Options) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(HealthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}
