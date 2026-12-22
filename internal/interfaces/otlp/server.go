package otlp

import (
	"crypto/tls"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/keepalive"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/recovery"
)

var (
	errNoTap          = errors.New("otlp server needs a token tap")
	errNoGate         = errors.New("otlp server needs an admission gate")
	errInvalidOptions = errors.New("invalid otlp server options")
)

type Guards struct {
	Tap         *Tap
	Gate        *admission.Gate
	Certificate *tls.Certificate
}

func NewServer(acceptor spanAcceptor, guards Guards, options Options) *grpc.Server {
	if guards.Tap == nil {
		panic(errNoTap)
	}
	if guards.Gate == nil {
		panic(errNoGate)
	}
	if err := options.validate(); err != nil {
		panic(err)
	}
	shared := newEvents(options)
	server := grpc.NewServer(serverOptions(shared, guards, options)...)
	receiver := &traceReceiver{
		acceptor: acceptor,
		events:   shared,
	}
	server.RegisterService(traceServiceDesc(guardedExport{
		gate:      guards.Tap,
		admission: guards.Gate,
		receiver:  receiver,
		events:    shared,
		holdLimit: options.SlotHoldLimit,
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
		grpc.ChainUnaryInterceptor(recovery.UnaryInterceptor(options.Logger)),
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
