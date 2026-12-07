package natsjs_test

import (
	"crypto/x509"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	loopbackURL     = "nats://127.0.0.1:4222"
	remoteURL       = "nats://10.0.0.1:4222"
	notLoopbackOne  = "NATS_URL: url 1 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE"
	urlShapeOne     = "NATS_URL: url 1 must be nats://host:port or tls://host:port"
	userinfoOne     = "NATS_URL: url 1 carries credentials, keep them out of the url and set NATS_CREDS_FILE"
	secretMarker    = "s3cr3t-marker"
	missingCertFile = "missing-client.pem"
	missingKeyFile  = "missing-client-key.pem"
)

var natsEnv = fielderrtest.Names{
	natsjs.FieldURLs:            "NATS_URL",
	natsjs.FieldName:            "INSTANCE",
	natsjs.FieldCredsFile:       "NATS_CREDS_FILE",
	natsjs.FieldTLSCAFile:       "NATS_TLS_CA_FILE",
	natsjs.FieldTLSCertFile:     "NATS_TLS_CERT_FILE",
	natsjs.FieldTLSKeyFile:      "NATS_TLS_KEY_FILE",
	natsjs.FieldPartitions:      "PARTITIONS",
	natsjs.FieldReplicas:        "STREAM_REPLICAS",
	natsjs.FieldStreamSize:      "STREAM_MAX_BYTES",
	natsjs.FieldDuplicateWindow: "STREAM_DUPLICATE_WINDOW",
}

func TestConnSettingsReportEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args func(*testing.T, *natsjs.ConnOptions)
		want []string
	}{
		{
			name: "plaintext on a loopback IP literal",
			args: func(*testing.T, *natsjs.ConnOptions) {},
			want: nil,
		},
		{
			name: "plaintext off loopback renders as the config check does",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
			},
			want: []string{notLoopbackOne},
		},
		{
			name: "each plaintext url off loopback is named by its position",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://localhost:4222", remoteURL}
			},
			want: []string{
				"NATS_URL: url 2 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
				"NATS_URL: url 3 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
			},
		},
		{
			name: "an unparsable url fails closed",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://%zz"}
			},
			want: []string{"NATS_URL: url 2 must be nats://host:port or tls://host:port"},
		},
		{
			name: "credentials in a url name the creds file and never echo",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://faultline:" + secretMarker + "@10.0.0.1:4222"}
			},
			want: []string{userinfoOne},
		},
		{
			name: "the same url twice",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, loopbackURL}
			},
			want: []string{"NATS_URL: url 2 repeats an earlier url"},
		},
		{
			name: "a scheme other than nats or tls",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"http://127.0.0.1:4222"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a url without a port names the address error",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://127.0.0.1"}
			},
			want: []string{urlShapeOne + " (address 127.0.0.1: missing port in address)"},
		},
		{
			name: "a url with a path",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://127.0.0.1:4222/x"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a url that does not parse never echoes its text",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://faultline:" + secretMarker + "@[::1"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a tls url off loopback",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"tls://10.0.0.1:4222"}
			},
			want: nil,
		},
		{
			name: "a CA file allows plaintext urls off loopback",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.TLSCAFile = "ca.pem"
			},
			want: nil,
		},
		{
			name: "a client certificate allows plaintext urls off loopback",
			args: func(t *testing.T, o *natsjs.ConnOptions) {
				client := tlstest.NewAuthority(t).Issue(t, clientName, x509.ExtKeyUsageClientAuth)
				o.URLs = []string{remoteURL}
				o.TLSCertFile = client.CertFile
				o.TLSKeyFile = client.KeyFile
			},
			want: nil,
		},
		{
			name: "neither creds nor a client certificate names both ways to identify",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.CredsFile = ""
			},
			want: []string{"NATS_CREDS_FILE: required, or set NATS_TLS_CERT_FILE and NATS_TLS_KEY_FILE"},
		},
		{
			name: "a client certificate pair that does not load",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSCertFile = missingCertFile
				o.TLSKeyFile = missingKeyFile
			},
			want: []string{"NATS_TLS_CERT_FILE: invalid key pair: open " + missingCertFile + ": no such file or directory"},
		},
		{
			name: "creds do not excuse a client certificate pair that does not load",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.CredsFile = "role.creds"
				o.TLSCertFile = missingCertFile
				o.TLSKeyFile = missingKeyFile
			},
			want: []string{"NATS_TLS_CERT_FILE: invalid key pair: open " + missingCertFile + ": no such file or directory"},
		},
		{
			name: "a client certificate without its key renders as the config check does",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSCertFile = "client.pem"
			},
			want: []string{"NATS_TLS_KEY_FILE: required with NATS_TLS_CERT_FILE"},
		},
		{
			name: "a client key without its certificate renders as the config check does",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSKeyFile = "client-key.pem"
			},
			want: []string{"NATS_TLS_CERT_FILE: required with NATS_TLS_KEY_FILE"},
		},
		{
			name: "no urls",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = nil
			},
			want: []string{"NATS_URL: must be set"},
		},
		{
			name: "a connect timeout just below a second",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.ConnectTimeout = time.Second - time.Nanosecond
			},
			want: []string{"natsjs.Timeouts: 999.999999ms must not be below 1s"},
		},
		{
			name: "a connect timeout of a second",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.ConnectTimeout = time.Second
			},
		},
		{
			name: "a connect timeout of a minute",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.ConnectTimeout = time.Minute
			},
		},
		{
			name: "a connect timeout just above a minute",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.ConnectTimeout = time.Minute + time.Nanosecond
			},
			want: []string{"natsjs.Timeouts: 1m0.000000001s must not be above 1m0s"},
		},
		{
			name: "every rule broken at once",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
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
				"natsjs.Timeouts: 0s must not be below 1s",
				notLoopbackOne,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsFor(t, []string{loopbackURL})
			tt.args(t, options)
			_, err := natsjs.NewConnSettings(options)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, natsEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
