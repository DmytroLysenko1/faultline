package main

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	otlpServerName   = "otlp"
	natsClientName   = "ingester"
	notLoopback      = "is not a loopback IP literal and needs TLS, set OTLP_TLS_CERT_FILE and OTLP_TLS_KEY_FILE"
	anyAddress       = "0.0.0.0:4317"
	loopbackHost     = "127.0.0.1"
	garbageFileName  = "garbage.pem"
	garbageFileBytes = "not a pem block"
	unreadablePair   = "OTLP_TLS_CERT_FILE: invalid key pair with OTLP_TLS_KEY_FILE: tls: failed to find any PEM data"
	unreadableNATS   = "NATS_TLS_CERT_FILE: invalid key pair with NATS_TLS_KEY_FILE: tls: failed to find any PEM data"
)

func issuedOTLPPair(t *testing.T) (*tlstest.Authority, tlsPair) {
	t.Helper()
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, otlpServerName, x509.ExtKeyUsageServerAuth)
	return authority, tlsPair{
		CertFile: issued.CertFile,
		KeyFile:  issued.KeyFile,
	}
}

func loadedOTLPCertificate(t *testing.T) (*tlstest.Authority, *tls.Certificate) {
	t.Helper()
	authority, pair := issuedOTLPPair(t)
	certificate, err := tls.LoadX509KeyPair(pair.CertFile, pair.KeyFile)
	if err != nil {
		t.Fatalf("load the otlp pair: %v", err)
	}
	return authority, &certificate
}

func subjectOf(certificate *tls.Certificate) string {
	if certificate == nil {
		return ""
	}
	return certificate.Leaf.Subject.CommonName
}

func loadIngestingRole(command string, values map[string]string) error {
	if command == commandAll {
		_, err := loadAll(processOf(values), clock.System{})
		return err
	}
	_, err := loadIngester(processOf(values), clock.System{})
	return err
}

func assertRefusedBeforeItsStack(t *testing.T, command string, values map[string]string, want string) {
	t.Helper()
	if err := loadIngestingRole(command, values); err == nil {
		t.Fatalf("%s accepted the config, realMain would start its stack and dial NATS", command)
	}
	assertRefused(t, command, values, want)
}

func TestANonLoopbackOTLPAddressWithoutTLSExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "any v4 address",
			args: anyAddress,
			want: `OTLP_GRPC_ADDR: "0.0.0.0:4317" ` + notLoopback,
		},
		{
			name: "localhost is a name and not a loopback literal",
			args: "localhost:4317",
			want: `OTLP_GRPC_ADDR: "localhost:4317" ` + notLoopback,
		},
		{
			name: "a short form of the loopback is no literal",
			args: "127.1:4317",
			want: `OTLP_GRPC_ADDR: "127.1:4317" ` + notLoopback,
		},
		{
			name: "any v6 address",
			args: "[::]:4317",
			want: `OTLP_GRPC_ADDR: "[::]:4317" ` + notLoopback,
		},
		{
			name: "an empty host would listen on every address",
			args: ":4317",
			want: `OTLP_GRPC_ADDR: invalid address ":4317" (host is empty)`,
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				values := processorEnvironment(t, map[string]string{
					envOTLPAddr: tt.args,
				})
				assertRefusedBeforeItsStack(t, command, values, tt.want)
			})
		}
	}
}

func TestALoopbackLiteralOrATLSPairListensWithoutRefusal(t *testing.T) {
	_, pair := issuedOTLPPair(t)
	type args struct {
		address string
		values  map[string]string
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "the v4 loopback",
			args: args{
				address: "127.0.0.1:4317",
			},
		},
		{
			name: "another v4 loopback",
			args: args{
				address: "127.0.0.2:4317",
			},
		},
		{
			name: "the v6 loopback",
			args: args{
				address: "[::1]:4317",
			},
		},
		{
			name: "the v6 loopback with a zone",
			args: args{
				address: "[::1%lo0]:4317",
			},
		},
		{
			name: "the v4 loopback mapped into v6",
			args: args{
				address: "[::ffff:127.0.0.1]:4317",
			},
		},
		{
			name: "any address with a TLS pair",
			args: args{
				address: anyAddress,
				values: map[string]string{
					envOTLPTLSCertFile: pair.CertFile,
					envOTLPTLSKeyFile:  pair.KeyFile,
				},
			},
			want: otlpServerName,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadIngest(environment(tt.args.values), tt.args.address)
			if err != nil {
				t.Fatalf("loadIngest(%q) = %v, want no error", tt.args.address, err)
			}
			difftest.Assert(t, "certificate subject", tt.want, subjectOf(got.Certificate))
		})
	}
}

func TestTheProcessorTakesAnyOTLPAddressWithoutTLS(t *testing.T) {
	values := processorEnvironment(t, map[string]string{
		envOTLPAddr: anyAddress,
	})
	if _, err := loadProcessor(processOf(values), clock.System{}); err != nil {
		t.Fatalf("loadProcessor = %v, want no error", err)
	}
}

func TestHalfATLSPairExitsWithTwo(t *testing.T) {
	_, pair := issuedOTLPPair(t)
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "an otlp certificate without its key",
			args: map[string]string{
				envOTLPTLSCertFile: pair.CertFile,
			},
			want: "OTLP_TLS_KEY_FILE: required with OTLP_TLS_CERT_FILE",
		},
		{
			name: "an otlp key without its certificate",
			args: map[string]string{
				envOTLPTLSKeyFile: pair.KeyFile,
			},
			want: "OTLP_TLS_CERT_FILE: required with OTLP_TLS_KEY_FILE",
		},
		{
			name: "a nats certificate without its key",
			args: map[string]string{
				envNATSTLSCertFile: pair.CertFile,
			},
			want: "NATS_TLS_KEY_FILE: required with NATS_TLS_CERT_FILE",
		},
		{
			name: "a nats key without its certificate",
			args: map[string]string{
				envNATSTLSKeyFile: pair.KeyFile,
			},
			want: "NATS_TLS_CERT_FILE: required with NATS_TLS_KEY_FILE",
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				assertRefusedBeforeItsStack(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}

func startTLSLayer(t *testing.T, address string, limits ingestConfig) (*rolestack.Layer, *rolestacktest.Running) {
	t.Helper()
	logs := &logtest.Buffer{}
	current := otlpLayer(&Config{
		OTLPAddr: address,
	}, limits, acceptingJournal(t), otlptest.AdmittingSource(t), clock.System{}, logtest.Logger(logs))
	running := rolestacktest.Run(t, logs, current)
	return &current, running
}

func dialTLSOTLP(t *testing.T, address string, pool *x509.CertPool) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS13,
		})),
		otlptest.WithTestToken(),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return conn
}

func exportedOver(t *testing.T, conn *grpc.ClientConn) bool {
	t.Helper()
	_, err := ptraceotlp.NewGRPCClient(conn).Export(t.Context(), routedRequest())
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
		ServerName: loopbackHost,
		MinVersion: tls.VersionTLS12,
		MaxVersion: highest,
		NextProtos: protocols,
	}
}

func TestTLSRefusesPlaintextAndTLS12AndNoALPN(t *testing.T) {
	authority, certificate := loadedOTLPCertificate(t)
	address := porttest.Free(t)
	limits := testIngest()
	limits.Certificate = certificate
	_, view := startTLSLayer(t, address, limits)
	pool := authority.Pool()
	h2 := []string{"h2"}
	tests := []struct {
		name string
		args func() bool
		want bool
	}{
		{
			name: "a TLS 1.3 gRPC client exports",
			args: func() bool {
				return exportedOver(t, dialTLSOTLP(t, address, pool))
			},
			want: true,
		},
		{
			name: "a raw TLS 1.3 client with h2 gets the server preface",
			args: func() bool {
				return answersOverRawTLS(t, address, rawTLSConfig(pool, tls.VersionTLS13, h2))
			},
			want: true,
		},
		{
			name: "a plaintext gRPC client is refused",
			args: func() bool {
				return exportedOver(t, otlptest.Dial(t, address))
			},
			want: false,
		},
		{
			name: "a TLS 1.2 client is refused",
			args: func() bool {
				return answersOverRawTLS(t, address, rawTLSConfig(pool, tls.VersionTLS12, h2))
			},
			want: false,
		},
		{
			name: "a TLS 1.3 client without ALPN is refused",
			args: func() bool {
				return answersOverRawTLS(t, address, rawTLSConfig(pool, tls.VersionTLS13, nil))
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "served", tt.want, tt.args())
		})
	}
	difftest.Assert(t, "stop code", rolestack.ExitOK, view.Stop())
}

func TestMarksHoldUnderTLS(t *testing.T) {
	authority, certificate := loadedOTLPCertificate(t)
	address := porttest.Free(t)
	limits := testIngest()
	limits.MaxConnections = 1
	limits.Certificate = certificate
	current, view := startTLSLayer(t, address, limits)
	client := dialTLSOTLP(t, address, authority.Pool())
	if !exportedOver(t, client) {
		t.Fatal("the first export over TLS failed")
	}
	type want struct {
		NewcomerClosed bool
		Exported       bool
		Refused        any
	}
	newcomerClosed := otlptest.ClosedByThePeer(t, otlptest.DialRaw(t, address))
	got := want{
		NewcomerClosed: newcomerClosed,
		Exported:       exportedOver(t, client),
		Refused:        otlptest.Group(t, current.StatsGroups(t.Context()), "connections")["refused"],
	}
	difftest.Assert(t, "stop code", rolestack.ExitOK, view.Stop())
	difftest.Assert(t, "a newcomer next to the only authenticated TLS connection", want{
		NewcomerClosed: true,
		Exported:       true,
		Refused:        uint64(1),
	}, got)
}

func TestAnUnreadableTLSPairExitsWithTwo(t *testing.T) {
	garbage := filepath.Join(t.TempDir(), garbageFileName)
	if err := os.WriteFile(garbage, []byte(garbageFileBytes), credsFileMode); err != nil {
		t.Fatalf("write: %v", err)
	}
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "otlp",
			args: map[string]string{
				envOTLPTLSCertFile: garbage,
				envOTLPTLSKeyFile:  garbage,
			},
			want: unreadablePair,
		},
		{
			name: "nats",
			args: map[string]string{
				envNATSTLSCertFile: garbage,
				envNATSTLSKeyFile:  garbage,
			},
			want: unreadableNATS,
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				assertRefusedBeforeItsStack(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}
