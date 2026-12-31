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

func Unserved(tb testing.TB, logger *slog.Logger) *limit.Unserved {
	tb.Helper()
	unserved, err := limit.NewUnserved(clocktest.Fixed{
		At: time.Unix(0, 0),
	}, logger)
	if err != nil {
		tb.Fatalf("NewUnserved: %v", err)
	}
	return unserved
}

func HealthRoutes(*connectapi.Options) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(connectapi.HealthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}
