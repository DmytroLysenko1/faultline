package otlp

import (
	"context"
	"errors"
	"fmt"
	"net"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

var (
	ErrExecutePanicked = errors.New("otlp span acceptor panicked, the span journal can no longer be trusted")
	errPanic           = errors.New("otlp request panicked")
	errExecutePanic    = errors.New("otlp span acceptor panicked")
	errNotAdmitted     = errors.New("otlp request not admitted")
)

type exportBody struct {
	read  func() (ptraceotlp.ExportRequest, error)
	abort func()
}

func (g guardedExport) run(ctx context.Context, held verdict, peer net.Addr, body exportBody) (ingest.AcceptResult, error) {
	release, err := g.admission.Enter(held.principal.TokenID, peer)
	if err != nil {
		return ingest.AcceptResult{}, fmt.Errorf("%w: %w", errNotAdmitted, err)
	}
	defer release()
	request, err := g.receive(ctx, body)
	if err != nil {
		return ingest.AcceptResult{}, err
	}
	return g.accept(ctx, request)
}

func (g guardedExport) receive(ctx context.Context, body exportBody) (ptraceotlp.ExportRequest, error) {
	request, fired, err := g.watchedRead(body)
	if caught, panicked := errors.AsType[*recovery.PanicError](err); panicked {
		g.events.panicked(ctx, panicRead, caught)
		return request, fmt.Errorf("read the request: %w: %w", errPanic, caught)
	}
	if fired {
		g.admission.Admission.SlotHeldTooLong()
		return request, fmt.Errorf("%w: %w", errNotAdmitted, admission.ErrSlotHeldTooLong)
	}
	return request, err
}

func (g guardedExport) watchedRead(body exportBody) (request ptraceotlp.ExportRequest, fired bool, err error) {
	fired, err = watched(g.holdLimit, body.abort, func() (failure error) {
		defer recovery.Catch(&failure)
		request, failure = body.read()
		return failure
	})
	return request, fired, err
}

func (g guardedExport) accept(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	result, err := g.watchedAccept(ctx, request)
	if batch, poisoned := errors.AsType[*ingest.BatchPanicError](err); poisoned {
		g.events.panicked(ctx, panicBatch, batch.Panic)
		return result, err
	}
	if caught, panicked := errors.AsType[*recovery.PanicError](err); panicked {
		g.events.panicked(ctx, panicExecute, caught)
		g.events.executePanicked()
		return result, fmt.Errorf("%w: %w: %w", errExecutePanic, errPanic, caught)
	}
	return result, err
}

func (g guardedExport) watchedAccept(
	ctx context.Context,
	request ptraceotlp.ExportRequest,
) (result ingest.AcceptResult, err error) {
	defer recovery.Catch(&err)
	return g.receiver.accept(ctx, request)
}
