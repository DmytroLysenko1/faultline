package apiunittest

import (
	"context"
	"net/http"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

type NoopTracer struct{}

func (NoopTracer) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

type RecordingTracer struct {
	Spans    *tracetest.SpanRecorder
	Provider *sdktrace.TracerProvider
}

func NewRecordingTracer() RecordingTracer {
	spans := tracetest.NewSpanRecorder()
	return RecordingTracer{
		Spans:    spans,
		Provider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)),
	}
}

func (r RecordingTracer) TracerProvider() trace.TracerProvider {
	return r.Provider
}

func (r RecordingTracer) Shutdown(ctx context.Context) error {
	return r.Provider.Shutdown(ctx)
}

func HealthRoutes(*connectapi.Options) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(connectapi.HealthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}
