package tracertest

import (
	"context"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type Recording struct {
	Spans    *tracetest.SpanRecorder
	Provider *sdktrace.TracerProvider
}

func NewRecording() Recording {
	spans := tracetest.NewSpanRecorder()
	return Recording{
		Spans:    spans,
		Provider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)),
	}
}

func (r Recording) TracerProvider() trace.TracerProvider {
	return r.Provider
}

func (r Recording) Shutdown(ctx context.Context) error {
	return r.Provider.Shutdown(ctx)
}
