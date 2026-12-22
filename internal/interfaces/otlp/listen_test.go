package otlp_test

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	missingKeyFile = "missing-key.pem"
)

type listenWant struct {
	Refusals []string
	Subject  string
}

func subjectOf(certificate *tls.Certificate) string {
	if certificate == nil {
		return ""
	}
	return certificate.Leaf.Subject.CommonName
}

func TestAListenerOffLoopbackNeedsAReadableTLSPair(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	tests := []struct {
		name string
		args otlp.Listen
		want listenWant
	}{
		{
			name: "plaintext on a loopback IP literal",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "127.0.0.1",
					Port: "4317",
				},
			},
		},
		{
			name: "plaintext on another loopback IP literal",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "127.0.0.2",
					Port: "4317",
				},
			},
		},
		{
			name: "plaintext on the v6 loopback",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "::1",
					Port: "4317",
				},
			},
		},
		{
			name: "plaintext on the v6 loopback with a zone",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "::1%lo0",
					Port: "4317",
				},
			},
		},
		{
			name: "plaintext on the v4 loopback mapped into v6",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "::ffff:127.0.0.1",
					Port: "4317",
				},
			},
		},
		{
			name: "plaintext on a short form of the loopback",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "127.1",
					Port: "4317",
				},
			},
			want: listenWant{
				Refusals: []string{
					`otlp.Address: "127.1:4317" is not a loopback IP literal and needs TLS, ` +
						"set otlp.TLSCertFile and otlp.TLSKeyFile",
				},
			},
		},
		{
			name: "plaintext on every v6 interface",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "::",
					Port: "4317",
				},
			},
			want: listenWant{
				Refusals: []string{
					`otlp.Address: "[::]:4317" is not a loopback IP literal and needs TLS, ` +
						"set otlp.TLSCertFile and otlp.TLSKeyFile",
				},
			},
		},
		{
			name: "plaintext on every interface renders as the config check does",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "",
					Port: "4317",
				},
			},
			want: listenWant{
				Refusals: []string{
					`otlp.Address: ":4317" is not a loopback IP literal and needs TLS, ` +
						"set otlp.TLSCertFile and otlp.TLSKeyFile",
				},
			},
		},
		{
			name: "plaintext on localhost",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "localhost",
					Port: "4317",
				},
			},
			want: listenWant{
				Refusals: []string{
					`otlp.Address: "localhost:4317" is not a loopback IP literal and needs TLS, ` +
						"set otlp.TLSCertFile and otlp.TLSKeyFile",
				},
			},
		},
		{
			name: "tls on every interface",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "",
					Port: "4317",
				},
				CertFile: issued.CertFile,
				KeyFile:  issued.KeyFile,
			},
			want: listenWant{
				Subject: tlstest.ServerName,
			},
		},
		{
			name: "a key file that does not exist is named on the key field",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "",
					Port: "4317",
				},
				CertFile: issued.CertFile,
				KeyFile:  missingKeyFile,
			},
			want: listenWant{
				Refusals: []string{"otlp.TLSKeyFile: invalid key pair: stat " + missingKeyFile + ": no such file or directory"},
			},
		},
		{
			name: "a certificate without its key is refused before the address",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "",
					Port: "4317",
				},
				CertFile: issued.CertFile,
			},
			want: listenWant{
				Refusals: []string{"otlp.TLSKeyFile: required with otlp.TLSCertFile"},
			},
		},
		{
			name: "a key without its certificate is refused before the address",
			args: otlp.Listen{
				Address: netaddr.ListenAddress{
					Host: "",
					Port: "4317",
				},
				KeyFile: issued.KeyFile,
			},
			want: listenWant{
				Refusals: []string{"otlp.TLSCertFile: required with otlp.TLSKeyFile"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			certificate, err := otlp.ListenCertificate(tt.args)
			got := listenWant{
				Refusals: fielderrtest.Render(err),
				Subject:  subjectOf(certificate),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("listen mismatch (-want +got):\n%s", diff)
			}
			if err != nil && !errors.Is(err, fielderr.ErrConfig) {
				t.Errorf("ListenCertificate = %v, want a config refusal", err)
			}
		})
	}
}

func TestAdmissionLimitsAreRefusedOutsideTheirRanges(t *testing.T) {
	type args struct {
		requestsPerSecond int
		maxConnections    int
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "the lowest of both",
			args: args{
				requestsPerSecond: 1,
				maxConnections:    1,
			},
		},
		{
			name: "the highest of both",
			args: args{
				requestsPerSecond: 100_000,
				maxConnections:    1024,
			},
		},
		{
			name: "a negative request rate",
			args: args{
				requestsPerSecond: -1,
				maxConnections:    64,
			},
			want: []string{"otlp.RequestsPerSecond: -1 must not be below 1"},
		},
		{
			name: "no request rate",
			args: args{
				requestsPerSecond: 0,
				maxConnections:    64,
			},
			want: []string{"otlp.RequestsPerSecond: 0 must not be below 1"},
		},
		{
			name: "a request rate above the highest",
			args: args{
				requestsPerSecond: 100_001,
				maxConnections:    64,
			},
			want: []string{"otlp.RequestsPerSecond: 100001 must not be above 100000"},
		},
		{
			name: "no connections",
			args: args{
				requestsPerSecond: 2000,
				maxConnections:    0,
			},
			want: []string{"otlp.MaxConnections: 0 must not be below 1"},
		},
		{
			name: "connections above the highest",
			args: args{
				requestsPerSecond: 2000,
				maxConnections:    1025,
			},
			want: []string{"otlp.MaxConnections: 1025 must not be above 1024"},
		},
		{
			name: "both out of range report both",
			args: args{
				requestsPerSecond: 0,
				maxConnections:    1025,
			},
			want: []string{
				"otlp.RequestsPerSecond: 0 must not be below 1",
				"otlp.MaxConnections: 1025 must not be above 1024",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := otlp.ValidateAdmission(tt.args.requestsPerSecond, tt.args.maxConnections)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnreadablePairIsRefusedOnTheCertificateAndNotOnTheAddress(t *testing.T) {
	garbage := tlstest.GarbagePEM(t)
	certificate, err := otlp.ListenCertificate(otlp.Listen{
		Address: netaddr.ListenAddress{
			Host: "",
			Port: "4317",
		},
		CertFile: garbage,
		KeyFile:  garbage,
	})
	if certificate != nil || !errors.Is(err, keypair.ErrInvalid) || !errors.Is(err, fielderr.ErrConfig) {
		t.Fatalf("ListenCertificate = %v, %v, want an invalid pair refused as config", certificate, err)
	}
	fields := make([]fielderr.Name, 0, 1)
	for _, leaf := range fielderr.Leaves(err) {
		fields = append(fields, leaf.Field)
	}
	if diff := cmp.Diff([]fielderr.Name{otlp.FieldTLSCertFile}, fields); diff != "" {
		t.Errorf("refused fields (-want +got):\n%s", diff)
	}
}
