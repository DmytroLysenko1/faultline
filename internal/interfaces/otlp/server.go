package otlp

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/mem"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

var (
	errNoTap                   = errors.New("otlp ingest needs a token tap")
	errNoAdmission             = errors.New("otlp ingest needs an admission")
	errNoGRPCListener          = errors.New("otlp ingest needs the connection listener of its grpc port")
	errOneListenerForBothPorts = errors.New("otlp ingest needs a connection listener of its own for each port")
	errInvalidOptions          = errors.New("invalid otlp ingest options")
)

type Guards struct {
	Tap         *Tap
	Admission   *admission.Admission
	Certificate *tls.Certificate
	GRPC        *connlimit.Listener
	HTTP        *connlimit.Listener
}

func (g Guards) validate() error {
	switch {
	case g.Tap == nil:
		return errNoTap
	case g.Admission == nil:
		return errNoAdmission
	case g.GRPC == nil:
		return errNoGRPCListener
	case g.GRPC == g.HTTP:
		return errOneListenerForBothPorts
	}
	return nil
}

func newGRPCServer(export guardedExport, guards Guards, codec *decodelimit.Codec, options Options) *grpc.Server {
	server := grpc.NewServer(serverOptions(guards, codec, options)...)
	server.RegisterService(traceServiceDesc(grpcExport{
		export: export,
	}), export.receiver)
	return server
}

func serveGRPC(server *grpc.Server, listener net.Listener) error {
	if err := server.Serve(listener); err != nil {
		return fmt.Errorf("serve otlp grpc: %w", err)
	}
	return nil
}

func serverOptions(guards Guards, codec *decodelimit.Codec, options Options) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.InTapHandle(guards.Tap.handle),
		grpc.ForceServerCodecV2(grpcCodec{
			Codec: codec,
		}),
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
		grpc.WaitForHandlers(true),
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
	return decodelimit.NewCodec(mem.DefaultBufferPool(), weigher, shared.decodeRejected)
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
