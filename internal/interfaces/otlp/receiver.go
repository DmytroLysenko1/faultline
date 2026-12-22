package otlp

import (
	"context"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/spanmap"
)

type spanAcceptor interface {
	Execute(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error)
}

type traceReceiver struct {
	acceptor spanAcceptor
}

func (r *traceReceiver) accept(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	return r.acceptor.Execute(ctx, spanmap.AcceptCommand(request.Traces()))
}
