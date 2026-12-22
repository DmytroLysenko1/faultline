package otlp

import (
	"context"
	"errors"
	"net"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
)

const (
	traceServiceName  = "opentelemetry.proto.collector.trace.v1.TraceService"
	exportMethodName  = "Export"
	traceServiceProto = "opentelemetry/proto/collector/trace/v1/trace_service.proto"
)

type answeredError struct {
	error
}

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

type grpcExport struct {
	export      guardedExport
	connections *connlimit.Listener
}

func traceServiceDesc(export grpcExport) *grpc.ServiceDesc {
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

func (e grpcExport) handle(
	_ any,
	ctx context.Context,
	decode func(any) error,
	_ grpc.UnaryServerInterceptor,
) (response any, err error) {
	defer e.export.catchPanic(ctx, &err)
	return e.serve(ctx, decode)
}

func (e grpcExport) serve(ctx context.Context, decode func(any) error) (any, error) {
	held, err := e.export.gate.enforce(ctx)
	defer held.stop()
	if err != nil {
		return nil, err
	}
	remote := remoteOf(ctx)
	visit := e.connections.Serving(remote)
	defer visit.Served()
	result, err := e.export.run(ctx, held, remote, grpcBody(held, decode))
	if err != nil {
		return nil, e.export.fail(ctx, held.principal, err)
	}
	e.export.events.accepted(ctx, result)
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
			if err := decode(request); err != nil {
				return request, answeredError{err}
			}
			return request, nil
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
	if answered, found := errors.AsType[answeredError](err); found {
		return answered.error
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
