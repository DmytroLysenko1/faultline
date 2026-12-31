package otlp

import (
	"context"
	"errors"
	"net"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

const (
	traceServiceName  = "opentelemetry.proto.collector.trace.v1.TraceService"
	exportMethodName  = "Export"
	traceServiceProto = "opentelemetry/proto/collector/trace/v1/trace_service.proto"
)

var errSecondMessage = errors.New("a call carries one export request, this one sent a second message")

type answeredError struct {
	error
	refusal string
}

type grpcRequest struct {
	ptraceotlp.ExportRequest
	decoded  bool
	reported bool
}

func (r *grpcRequest) refusalOf(err error) string {
	if r.reported {
		return ""
	}
	switch status.Code(err) {
	case codes.ResourceExhausted:
		return refusedBodyTooLarge.String()
	case codes.Internal:
		return r.unreadable()
	default:
		return ""
	}
}

func (r *grpcRequest) unreadable() string {
	if r.decoded {
		return reasonSecondMessage
	}
	return reasonUnreadable
}

type grpcCodec struct {
	*decodelimit.Codec
}

func (c grpcCodec) Unmarshal(data mem.BufferSlice, value any) error {
	request, ok := value.(*grpcRequest)
	if !ok {
		return c.Codec.Unmarshal(data, value)
	}
	if request.decoded {
		return errSecondMessage
	}
	err := c.Codec.Unmarshal(data, value)
	request.decoded = err == nil
	request.reported = err != nil
	return err
}

type exportAcceptor interface {
	accept(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error)
}

type guardedExport struct {
	gate        *Tap
	connections *connlimit.Listener
	admission   *admission.Admission
	receiver    exportAcceptor
	events      *events
	holdLimit   time.Duration
}

type grpcExport struct {
	export guardedExport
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
	held, err := e.enforce(ctx)
	defer held.stop()
	if err != nil {
		return nil, err
	}
	visit := e.export.connections.Authenticated(remoteOf(ctx), held.principal.TokenID)
	defer visit.Served()
	result, err := e.export.run(ctx, held, grpcBody(held, decode))
	if err != nil {
		return nil, e.export.fail(ctx, held.principal, err)
	}
	e.export.events.accepted(ctx, result)
	return responseOf(result), nil
}

func (e grpcExport) enforce(ctx context.Context) (verdict, error) {
	found := verdictOf(ctx)
	if caught, panicked := errors.AsType[*recovery.PanicError](found.refusal); panicked {
		return found, e.export.panicked(ctx, caught)
	}
	return e.export.gate.enforce(ctx)
}

func (g guardedExport) catchPanic(ctx context.Context, err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}
	*err = g.panicked(ctx, recovery.Recovered(recovered))
}

func (g guardedExport) panicked(ctx context.Context, caught *recovery.PanicError) error {
	g.events.panicked(ctx, panicHandler, caught)
	return internalStatus(nil).Err()
}

func grpcBody(held verdict, decode func(any) error) exportBody {
	return exportBody{
		read: func() (ptraceotlp.ExportRequest, error) {
			request := &grpcRequest{
				ExportRequest: ptraceotlp.NewExportRequest(),
			}
			if err := decode(request); err != nil {
				return request.ExportRequest, answeredError{
					error:   err,
					refusal: request.refusalOf(err),
				}
			}
			return request.ExportRequest, nil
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
		g.events.bodyRefused(ctx, principal.TokenID, answered)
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
