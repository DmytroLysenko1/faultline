package otlp

import (
	"crypto/tls"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/keepalive"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

var (
	errNoTap          = errors.New("otlp server needs a token tap")
	errNoAdmission    = errors.New("otlp server needs an admission")
	errNoGRPCListener = errors.New("otlp server needs the connection listener of its grpc port")
	errInvalidOptions = errors.New("invalid otlp server options")
)

type Guards struct {
	Tap         *Tap
	Admission   *admission.Admission
	Certificate *tls.Certificate
	GRPC        *connlimit.Listener
}

func (g Guards) validate() error {
	switch {
	case g.Tap == nil:
		return errNoTap
	case g.Admission == nil:
		return errNoAdmission
	case g.GRPC == nil:
		return errNoGRPCListener
	}
	return nil
}

func NewServer(acceptor spanAcceptor, guards Guards, options Options) *grpc.Server {
	if err := guards.validate(); err != nil {
		panic(err)
	}
	if err := options.validate(); err != nil {
		panic(err)
	}
	shared := newEvents(options)
	server := grpc.NewServer(serverOptions(shared, guards, options)...)
	receiver := &traceReceiver{
		acceptor: acceptor,
	}
	server.RegisterService(traceServiceDesc(grpcExport{
		export: guardedExport{
			gate: guards.Tap,
			admission: &admission.Gate{
				Admission: guards.Admission,
				Marks:     guards.GRPC,
			},
			receiver:  receiver,
			events:    shared,
			holdLimit: options.SlotHoldLimit,
		},
		connections: guards.GRPC,
	}), receiver)
	return server
}

func serverOptions(shared *events, guards Guards, options Options) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.InTapHandle(guards.Tap.handle),
		grpc.ForceServerCodecV2(decodeCodec(shared)),
		grpc.MaxRecvMsgSize(MaxRecvMsgBytes),
		grpc.MaxHeaderListSize(MaxHeaderListBytes),
		grpc.MaxConcurrentStreams(MaxConcurrentStreams),
		grpc.StaticStreamWindowSize(StreamWindowBytes),
		grpc.StaticConnWindowSize(ConnWindowBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             KeepaliveMinTime,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(serverParameters(options.Keepalive)),
		grpc.ConnectionTimeout(ConnectionTimeout),
		transportSecurity(guards.Certificate),
	}
}

func transportSecurity(certificate *tls.Certificate) grpc.ServerOption {
	if certificate == nil {
		return grpc.EmptyServerOption{}
	}
	return grpc.Creds(credentials.NewTLS(grpcTLS(certificate)))
}

func decodeCodec(shared *events) *decodelimit.Codec {
	weigher := decodelimit.NewWeigher(decodelimit.Limits{
		MaxDecodedBytes: MaxDecodedBytes,
		MaxNestingDepth: MaxNestingDepth,
	})
	return decodelimit.NewCodec(weigher, shared.decodeRejected)
}

func serverParameters(settings Keepalive) keepalive.ServerParameters {
	return keepalive.ServerParameters{
		Time:                  settings.Time,
		Timeout:               settings.Timeout,
		MaxConnectionIdle:     settings.MaxConnectionIdle,
		MaxConnectionAge:      settings.MaxConnectionAge,
		MaxConnectionAgeGrace: settings.MaxConnectionAgeGrace,
	}
}
