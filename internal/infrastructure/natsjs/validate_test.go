package natsjs_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const (
	loopbackURL    = "nats://127.0.0.1:4222"
	remoteURL      = "nats://10.0.0.1:4222"
	notLoopbackOne = "NATS_URL: url 1 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE"
	notLoopbackTwo = "NATS_URL: url 2 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE"
)

var natsEnv = fielderrtest.Names{
	natsjs.FieldURLs:        "NATS_URL",
	natsjs.FieldName:        "INSTANCE",
	natsjs.FieldTLSCAFile:   "NATS_TLS_CA_FILE",
	natsjs.FieldTLSCertFile: "NATS_TLS_CERT_FILE",
	natsjs.FieldTLSKeyFile:  "NATS_TLS_KEY_FILE",
}

func TestConnOptionsReportEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args func(*natsjs.ConnOptions)
		want []string
	}{
		{
			name: "plaintext on a loopback IP literal",
			args: func(*natsjs.ConnOptions) {},
			want: nil,
		},
		{
			name: "plaintext off loopback renders as the config check does",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
			},
			want: []string{notLoopbackOne},
		},
		{
			name: "each plaintext url off loopback is named by its position",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://localhost:4222", remoteURL}
			},
			want: []string{
				"NATS_URL: url 2 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
				"NATS_URL: url 3 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
			},
		},
		{
			name: "an unparsable url fails closed",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://%zz"}
			},
			want: []string{notLoopbackTwo},
		},
		{
			name: "a tls url off loopback",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"tls://10.0.0.1:4222"}
			},
			want: nil,
		},
		{
			name: "a CA file allows plaintext urls off loopback",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.TLSCAFile = "ca.pem"
			},
			want: nil,
		},
		{
			name: "a client certificate allows plaintext urls off loopback",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.TLSCertFile = "client.pem"
				o.TLSKeyFile = "client-key.pem"
			},
			want: nil,
		},
		{
			name: "a client certificate without its key renders as the config check does",
			args: func(o *natsjs.ConnOptions) {
				o.TLSCertFile = "client.pem"
			},
			want: []string{"NATS_TLS_KEY_FILE: required with NATS_TLS_CERT_FILE"},
		},
		{
			name: "a client key without its certificate renders as the config check does",
			args: func(o *natsjs.ConnOptions) {
				o.TLSKeyFile = "client-key.pem"
			},
			want: []string{"NATS_TLS_CERT_FILE: required with NATS_TLS_KEY_FILE"},
		},
		{
			name: "no urls",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = nil
			},
			want: []string{"NATS_URL: must be set"},
		},
		{
			name: "every rule broken at once",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.Name = ""
				o.Clock = nil
				o.TLSKeyFile = "client-key.pem"
				o.ConnectTimeout = 0
			},
			want: []string{
				"INSTANCE: must be set",
				"a clock is required",
				"NATS_TLS_CERT_FILE: required with NATS_TLS_KEY_FILE",
				"natsjs.Timeouts: connect timeout 0s must be positive",
				notLoopbackOne,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsFor([]string{loopbackURL})
			tt.args(options)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(options.Validate(), natsEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNoConnOptionsAreReported(t *testing.T) {
	var options *natsjs.ConnOptions
	want := []string{"none given"}
	if diff := cmp.Diff(want, fielderrtest.Render(options.Validate(), natsEnv)); diff != "" {
		t.Errorf("leaves mismatch (-want +got):\n%s", diff)
	}
}
