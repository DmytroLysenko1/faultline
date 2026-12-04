package selftraceunittest

import (
	"context"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
)

func Opened(tracing selftraceunit.Tracing) selftraceunit.Opener {
	return func(context.Context, string, *slog.Logger) (selftraceunit.Tracing, error) {
		return tracing, nil
	}
}
