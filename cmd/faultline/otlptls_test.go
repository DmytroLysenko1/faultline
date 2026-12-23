package main

import (
	"crypto/x509"
	"path/filepath"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	natsClientName = "ingester"
	notLoopback    = "is not a loopback IP literal and needs TLS, set OTLP_TLS_CERT_FILE and OTLP_TLS_KEY_FILE"
	anyAddress     = "0.0.0.0:4317"
	missingPEM     = "missing.pem"
)

func pairRefusal(t *testing.T, certEnv, keyEnv string, pair tlsPair) string {
	t.Helper()
	_, err := keypair.Load(keypair.Files{
		CertField: fielderr.Name(certEnv),
		KeyField:  fielderr.Name(keyEnv),
		CertFile:  pair.CertFile,
		KeyFile:   pair.KeyFile,
	})
	lines := fielderrtest.Render(err)
	if len(lines) != 1 {
		t.Fatalf("keypair.Load refused %q, want exactly one line", lines)
	}
	return lines[0]
}

func issuedOTLPPair(t *testing.T) tlsPair {
	t.Helper()
	issued := tlstest.NewAuthority(t).Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	return tlsPair{
		CertFile: issued.CertFile,
		KeyFile:  issued.KeyFile,
	}
}

func TestANonLoopbackOTLPAddressWithoutTLSExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "every interface on the gRPC port",
			args: map[string]string{
				envOTLPAddr: anyAddress,
			},
			want: `OTLP_GRPC_ADDR: "0.0.0.0:4317" ` + notLoopback,
		},
		{
			name: "a host name on the HTTP port",
			args: map[string]string{
				envOTLPHTTPAddr: "localhost:4318",
			},
			want: `OTLP_HTTP_ADDR: "localhost:4318" ` + notLoopback,
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				assertRefusedWithTheLine(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}

func TestAMissingOTLPPairIsRefusedOnItsField(t *testing.T) {
	missing := filepath.Join(t.TempDir(), missingPEM)
	pair := tlsPair{
		CertFile: missing,
		KeyFile:  missing,
	}
	values := processorEnvironment(t, map[string]string{
		envOTLPAddr:        anyAddress,
		envOTLPTLSCertFile: pair.CertFile,
		envOTLPTLSKeyFile:  pair.KeyFile,
	})

	assertRefusedWithTheLine(t, commandIngester, values, pairRefusal(t, envOTLPTLSCertFile, envOTLPTLSKeyFile, pair))
}

func TestALoopbackLiteralOrATLSPairListensWithoutRefusal(t *testing.T) {
	pair := issuedOTLPPair(t)
	type args struct {
		address string
		values  map[string]string
	}
	tests := []struct {
		name string
		args args
	}{
		{
			name: "the v4 loopback",
			args: args{
				address: "127.0.0.1:4317",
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
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				values := processorEnvironment(t, tt.args.values)
				values[envOTLPAddr] = tt.args.address
				if err := builtIngestingRole(command, values); err != nil {
					t.Fatalf("build %s on %q = %v, want no refusal", command, tt.args.address, err)
				}
			})
		}
	}
}

func builtIngestingRole(command string, values map[string]string) error {
	if command == commandAll {
		return builtRole(values, allRole())
	}
	return builtRole(values, ingesterRole())
}

func TestTheProcessorTakesAnyOTLPAddressWithoutTLS(t *testing.T) {
	values := processorEnvironment(t, map[string]string{
		envOTLPAddr:     anyAddress,
		envOTLPHTTPAddr: "0.0.0.0:4318",
	})
	if _, err := loadProcessor(processOf(values), clock.System{}); err != nil {
		t.Fatalf("loadProcessor = %v, want no error", err)
	}
}

func TestHalfATLSPairExitsWithTwo(t *testing.T) {
	pair := issuedOTLPPair(t)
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
				assertRefusedWithTheLine(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}

func TestAnUnreadableTLSPairExitsWithTwo(t *testing.T) {
	garbage := tlstest.GarbagePEM(t)
	garbagePair := tlsPair{
		CertFile: garbage,
		KeyFile:  garbage,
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
			want: pairRefusal(t, envOTLPTLSCertFile, envOTLPTLSKeyFile, garbagePair),
		},
		{
			name: "nats",
			args: map[string]string{
				envNATSTLSCertFile: garbage,
				envNATSTLSKeyFile:  garbage,
			},
			want: pairRefusal(t, envNATSTLSCertFile, envNATSTLSKeyFile, garbagePair),
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				assertRefusedWithTheLine(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}
