package otlp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	tlsServerName  = "otlp"
	loopbackListen = "127.0.0.1:0"
	loopbackIP     = "127.0.0.1"
	tcpNetwork     = "tcp"
)

type serverHandshake struct {
	Accepted bool
	NoHTTP2  bool
}

type clientHello struct {
	highest   uint16
	protocols []string
}

func TestTheServerTLSAcceptsOnlyTLS13WithH2(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, tlsServerName, x509.ExtKeyUsageServerAuth)
	certificate, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load the server pair: %v", err)
	}
	tests := []struct {
		name string
		args clientHello
		want serverHandshake
	}{
		{
			name: "TLS 1.3 with h2 is accepted",
			args: clientHello{
				highest:   tls.VersionTLS13,
				protocols: []string{http2Protocol.String()},
			},
			want: serverHandshake{
				Accepted: true,
			},
		},
		{
			name: "TLS 1.2 with h2 is refused",
			args: clientHello{
				highest:   tls.VersionTLS12,
				protocols: []string{http2Protocol.String()},
			},
		},
		{
			name: "TLS 1.3 without ALPN is refused whatever grpc enforces",
			args: clientHello{
				highest: tls.VersionTLS13,
			},
			want: serverHandshake{
				NoHTTP2: true,
			},
		},
		{
			name: "TLS 1.3 offering only http/1.1 is refused",
			args: clientHello{
				highest:   tls.VersionTLS13,
				protocols: []string{http1Protocol.String()},
			},
			want: serverHandshake{
				NoHTTP2: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &tls.Config{
				RootCAs:    authority.Pool(),
				ServerName: loopbackIP,
				MinVersion: tls.VersionTLS12,
				MaxVersion: tt.args.highest,
				NextProtos: tt.args.protocols,
			}

			err := handshakeOverLoopback(t, grpcTLS(&certificate), client)

			got := serverHandshake{
				Accepted: err == nil,
				NoHTTP2:  errors.Is(err, errNoHTTP2),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("server handshake (-want +got):\n%s; err = %v", diff, err)
			}
		})
	}
}

type pinnedTLS struct {
	MinVersion       uint16
	NextProtos       []string
	VerifyConnection bool
	Certificates     int
}

func TestTheHTTPTLSIsTLS13WithHTTP1AndNoProtocolCheck(t *testing.T) {
	certificate := tls.Certificate{}
	config := httpTLS(&certificate)
	want := pinnedTLS{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"http/1.1"},
		Certificates: 1,
	}
	got := pinnedTLS{
		MinVersion:       config.MinVersion,
		NextProtos:       config.NextProtos,
		VerifyConnection: config.VerifyConnection != nil,
		Certificates:     len(config.Certificates),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("the 4318 TLS config (-want +got):\n%s", diff)
	}
}

func handshakeOverLoopback(t *testing.T, server, client *tls.Config) error {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), tcpNetwork, loopbackListen)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer closeOrReport(t, listener)
	var wg sync.WaitGroup
	wg.Go(func() {
		dialClient(t, listener.Addr().String(), client)
	})
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	handshakeErr := tls.Server(accepted, server).HandshakeContext(t.Context())
	closeOrReport(t, accepted)
	wg.Wait()
	return handshakeErr
}

func dialClient(t *testing.T, address string, client *tls.Config) {
	var dialer net.Dialer
	raw, err := dialer.DialContext(t.Context(), tcpNetwork, address)
	if err != nil {
		t.Errorf("dial: %v", err)
		return
	}
	defer closeOrReport(t, raw)
	if err := tls.Client(raw, client).HandshakeContext(t.Context()); err != nil {
		t.Logf("the server refused the client: %v", err)
	}
}

type closer interface {
	Close() error
}

func closeOrReport(t *testing.T, resource closer) {
	if err := resource.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("close: %v", err)
	}
}
