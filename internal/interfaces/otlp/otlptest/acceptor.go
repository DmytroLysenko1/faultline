package otlptest

import (
	"context"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
)

type AcceptorFunc func(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error)

func (f AcceptorFunc) Execute(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error) {
	return f(ctx, command)
}
