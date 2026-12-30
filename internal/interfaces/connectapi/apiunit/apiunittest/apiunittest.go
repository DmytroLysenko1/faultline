package apiunittest

import (
	"log/slog"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

type NoopTracer struct{}

func (NoopTracer) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

func Refusals(tb testing.TB, logger *slog.Logger) *limit.Refusals {
	tb.Helper()
	refusals, err := limit.NewRefusals(clocktest.Fixed{
		At: time.Unix(0, 0),
	}, logger)
	if err != nil {
		tb.Fatalf("NewRefusals: %v", err)
	}
	return refusals
}

func HealthRoutes(*connectapi.Options) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(connectapi.HealthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}
