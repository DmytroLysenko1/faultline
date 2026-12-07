package otlp_test

import (
	"crypto/tls"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

var listenEnv = fielderrtest.Names{
	otlp.FieldAddress:     "OTLP_ADDR",
	otlp.FieldTLSCertFile: "OTLP_TLS_CERT_FILE",
	otlp.FieldTLSKeyFile:  "OTLP_TLS_KEY_FILE",
}

type listenArgs struct {
	address     string
	certificate *tls.Certificate
}

func TestAListenerOffLoopbackNeedsTLS(t *testing.T) {
	tests := []struct {
		name string
		args listenArgs
		want []string
	}{
		{
			name: "plaintext on a loopback IP literal",
			args: listenArgs{
				address: "127.0.0.1:4317",
			},
			want: nil,
		},
		{
			name: "plaintext on every interface renders as the config check does",
			args: listenArgs{
				address: ":4317",
			},
			want: []string{
				`OTLP_ADDR: ":4317" is not a loopback IP literal and needs TLS, set OTLP_TLS_CERT_FILE and OTLP_TLS_KEY_FILE`,
			},
		},
		{
			name: "plaintext on localhost",
			args: listenArgs{
				address: "localhost:4317",
			},
			want: []string{
				`OTLP_ADDR: "localhost:4317" is not a loopback IP literal and needs TLS, ` +
					"set OTLP_TLS_CERT_FILE and OTLP_TLS_KEY_FILE",
			},
		},
		{
			name: "tls on every interface",
			args: listenArgs{
				address:     ":4317",
				certificate: &tls.Certificate{},
			},
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := otlp.ValidateListen(tt.args.address, tt.args.certificate)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, listenEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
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
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, nil)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}
