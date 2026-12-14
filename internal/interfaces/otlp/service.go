package otlp

import (
	"context"
	"errors"
	"net"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

const (
	traceServiceName  = "opentelemetry.proto.collector.trace.v1.TraceService"
	exportMethodName  = "Export"
	traceServiceProto = "opentelemetry/proto/collector/trace/v1/trace_service.proto"
)

type exportAcceptor interface {
	accept(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error)
}

type guardedExport struct {
	gate      *Tap
	admission *admission.Gate
	receiver  exportAcceptor
	events    *events
	holdLimit time.Duration
}

func traceServiceDesc(export guardedExport) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: traceServiceName,
		HandlerType: (*exportAcceptor)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: exportMethodName,
				Handler:    export.handle,
			},
		},
		Metadata: traceServiceProto,
	}
}

func (g guardedExport) handle(
	_ any,
	ctx context.Context,
	decode func(any) error,
	_ grpc.UnaryServerInterceptor,
) (response any, err error) {
	defer g.catchPanic(ctx, &err)
	return g.serve(ctx, decode)
}

func (g guardedExport) serve(ctx context.Context, decode func(any) error) (any, error) {
	held, err := g.gate.enforce(ctx)
	defer held.stop()
	if err != nil {
		return nil, err
	}
	result, err := g.run(ctx, held, remoteOf(ctx), grpcBody(held, decode))
	if err != nil {
		return nil, g.fail(ctx, held.principal, err)
	}
	g.events.accepted(ctx, result)
	return responseOf(result), nil
}

func (g guardedExport) catchPanic(ctx context.Context, err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}
	g.events.handlerPanicked(ctx, recovered)
	*err = internalStatus(nil).Err()
}

func grpcBody(held verdict, decode func(any) error) exportBody {
	return exportBody{
		read: func() (ptraceotlp.ExportRequest, error) {
			request := ptraceotlp.NewExportRequest()
			return request, decode(request)
		},
		abort: func() {
			held.cancel(admission.ErrSlotHeldTooLong)
		},
	}
}

func (g guardedExport) fail(ctx context.Context, principal ingestauth.Principal, err error) error {
	if errors.Is(err, errNotAdmitted) {
		return g.refuse(ctx, principal, err)
	}
	if _, decoded := status.FromError(err); decoded {
		return err
	}
	outcome := failureOf(err)
	outcome.report(g.events, ctx, err)
	return outcome.status.Err()
}

func (g guardedExport) refuse(ctx context.Context, principal ingestauth.Principal, err error) error {
	outcome := admissionFailureOf(err)
	outcome.report(g.events, ctx, principal.TokenID, err)
	return outcome.status.Err()
}

func remoteOf(ctx context.Context) net.Addr {
	remote, found := peer.FromContext(ctx)
	if !found {
		return nil
	}
	return remote.Addr
}
