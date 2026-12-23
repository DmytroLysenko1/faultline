package otlpunit

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"testing"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	http2Protocol = "h2"
)

type tlsServing struct {
	Address     string
	HTTPAddress string
	Pool        *x509.CertPool
	Layer       rolestack.Layer
	Running     *rolestacktest.Running
}

func startTLSLayer(t *testing.T, connections int) tlsServing {
	t.Helper()
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	logs := &logtest.Buffer{}
	config := withHTTP(servingConfig(porttest.LoopbackAddress(), connections, logs))
	config.TLSCertFile = issued.CertFile
	config.TLSKeyFile = issued.KeyFile
	current := layerOf(t, config, tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
	running := rolestacktest.Run(t, logs, current)
	return tlsServing{
		Address:     rolestacktest.ListeningAddress(t, logs.Records(t), Component),
		HTTPAddress: rolestacktest.ListeningAddress(t, logs.Records(t), ComponentHTTP),
		Pool:        authority.Pool(),
		Layer:       current,
		Running:     running,
	}
}

func dialTLS(t *testing.T, address string, pool *x509.CertPool) *grpc.ClientConn {
	t.Helper()
	return otlptest.Dial(t, address, grpc.WithTransportCredentials(credentials.NewTLS(clientTLS(pool))))
}

func clientTLS(pool *x509.CertPool) *tls.Config {
	return &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS13,
	}
}

func postedOver(t *testing.T, transport *http.Transport, origin string) bool {
	t.Helper()
	status, err := postOneSpan(t.Context(), clientOver(t, transport), origin+otlptest.TracesPath)
	return err == nil && status == http.StatusOK
}

func exportedOver(t *testing.T, conn *grpc.ClientConn) bool {
	t.Helper()
	_, err := ptraceotlp.NewGRPCClient(conn).Export(t.Context(), oneSpanRequest())
	return err == nil
}

func answersOverRawTLS(t *testing.T, address string, config *tls.Config) bool {
	t.Helper()
	conn := tls.Client(otlptest.DialRaw(t, address), config)
	if err := conn.HandshakeContext(t.Context()); err != nil {
		return false
	}
	return otlptest.Answers(t, conn)
}

func rawTLSConfig(pool *x509.CertPool, highest uint16, protocols []string) *tls.Config {
	return &tls.Config{
		RootCAs:    pool,
		ServerName: porttest.LoopbackHost,
		MinVersion: tls.VersionTLS12,
		MaxVersion: highest,
		NextProtos: protocols,
	}
}

func TestACertificateMakesBothOTLPPortsTLSOnly(t *testing.T) {
	serving := startTLSLayer(t, maxConnections)
	type accepted struct {
		GRPC      bool
		GRPCPlain bool
		HTTP      bool
		HTTPPlain bool
	}
	got := accepted{
		GRPC:      exportedOver(t, dialTLS(t, serving.Address, serving.Pool)),
		GRPCPlain: exportedOver(t, otlptest.Dial(t, serving.Address)),
		HTTP: postedOver(t, &http.Transport{
			TLSClientConfig: clientTLS(serving.Pool),
		}, "https://"+serving.HTTPAddress),
		HTTPPlain: postedOver(t, &http.Transport{}, "http://"+serving.HTTPAddress),
	}
	difftest.Assert(t, "stop code", rolestack.ExitOK, serving.Running.Stop())
	difftest.Assert(t, "exports accepted with a certificate", accepted{
		GRPC: true,
		HTTP: true,
	}, got)
}

func TestTLSRefusesPlaintextAndTLS12AndNoALPN(t *testing.T) {
	serving := startTLSLayer(t, maxConnections)
	h2 := []string{http2Protocol}
	tests := []struct {
		name string
		args func() bool
		want bool
	}{
		{
			name: "a TLS 1.3 gRPC client exports",
			args: func() bool {
				return exportedOver(t, dialTLS(t, serving.Address, serving.Pool))
			},
			want: true,
		},
		{
			name: "a raw TLS 1.3 client with h2 gets the server preface",
			args: func() bool {
				return answersOverRawTLS(t, serving.Address, rawTLSConfig(serving.Pool, tls.VersionTLS13, h2))
			},
			want: true,
		},
		{
			name: "a plaintext gRPC client is refused",
			args: func() bool {
				return exportedOver(t, otlptest.Dial(t, serving.Address))
			},
			want: false,
		},
		{
			name: "a TLS 1.2 client is refused",
			args: func() bool {
				return answersOverRawTLS(t, serving.Address, rawTLSConfig(serving.Pool, tls.VersionTLS12, h2))
			},
			want: false,
		},
		{
			name: "a TLS 1.3 client without ALPN is refused",
			args: func() bool {
				return answersOverRawTLS(t, serving.Address, rawTLSConfig(serving.Pool, tls.VersionTLS13, nil))
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "served", tt.want, tt.args())
		})
	}
	difftest.Assert(t, "stop code", rolestack.ExitOK, serving.Running.Stop())
}

func TestMarksHoldUnderTLS(t *testing.T) {
	serving := startTLSLayer(t, 1)
	client := dialTLS(t, serving.Address, serving.Pool)
	if !exportedOver(t, client) {
		t.Fatal("the first export over TLS failed")
	}
	type want struct {
		NewcomerClosed bool
		Exported       bool
		Refused        any
	}
	newcomerClosed := otlptest.ClosedByThePeer(t, otlptest.DialRaw(t, serving.Address))
	got := want{
		NewcomerClosed: newcomerClosed,
		Exported:       exportedOver(t, client),
		Refused:        otlptest.Group(t, serving.Layer.StatsGroups(t.Context()), "connections")["refused"],
	}
	difftest.Assert(t, "stop code", rolestack.ExitOK, serving.Running.Stop())
	difftest.Assert(t, "a newcomer next to the only authenticated TLS connection", want{
		NewcomerClosed: true,
		Exported:       true,
		Refused:        uint64(1),
	}, got)
}
