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
	urlShapeOne    = "NATS_URL: url 1 must be nats://host:port or tls://host:port"
	userinfoOne    = "NATS_URL: url 1 carries credentials, keep them out of the url and set NATS_CREDS_FILE"
	secretMarker   = "s3cr3t-marker"
)

var natsEnv = fielderrtest.Names{
	natsjs.FieldURLs:        "NATS_URL",
	natsjs.FieldName:        "INSTANCE",
	natsjs.FieldCredsFile:   "NATS_CREDS_FILE",
	natsjs.FieldTLSCAFile:   "NATS_TLS_CA_FILE",
	natsjs.FieldTLSCertFile: "NATS_TLS_CERT_FILE",
	natsjs.FieldTLSKeyFile:  "NATS_TLS_KEY_FILE",
}

func TestConnSettingsReportEveryBrokenRuleAgainstItsField(t *testing.T) {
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
			want: []string{"NATS_URL: url 2 must be nats://host:port or tls://host:port"},
		},
		{
			name: "credentials in a url name the creds file and never echo",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://faultline:" + secretMarker + "@10.0.0.1:4222"}
			},
			want: []string{userinfoOne},
		},
		{
			name: "the same url twice",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, loopbackURL}
			},
			want: []string{"NATS_URL: url 2 repeats an earlier url"},
		},
		{
			name: "a scheme other than nats or tls",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"http://127.0.0.1:4222"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a url without a port names the address error",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://127.0.0.1"}
			},
			want: []string{urlShapeOne + " (address 127.0.0.1: missing port in address)"},
		},
		{
			name: "a url with a path",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://127.0.0.1:4222/x"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a url that does not parse never echoes its text",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://faultline:" + secretMarker + "@[::1"}
			},
			want: []string{urlShapeOne},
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
			_, err := natsjs.NewConnSettings(options)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, natsEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
