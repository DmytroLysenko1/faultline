package natsjs_test

import (
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	loopbackURL      = "nats://127.0.0.1:4222"
	remoteURL        = "nats://10.0.0.1:4222"
	notLoopbackOne   = "natsjs.URLs: url 1 is not a loopback IP literal and needs TLS, use tls:// or set natsjs.TLSCAFile"
	urlShapeOne      = "natsjs.URLs: url 1 must be nats://host:port or tls://host:port"
	userinfoOne      = "natsjs.URLs: url 1 carries credentials, keep them out of the url"
	secretMarker     = "s3cr3t-marker"
	missingCertFile  = "missing-client.pem"
	missingKeyFile   = "missing-client-key.pem"
	missingCredsFile = "missing.creds"
)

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
			name: "localhost is a name and not a loopback literal",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://localhost:4222"}
			},
			want: []string{notLoopbackOne},
		},
		{
			name: "the v6 loopback over nats://",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://[::1]:4222"}
			},
			want: nil,
		},
		{
			name: "a url that does not parse fails closed on its shape alone",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://[::1"}
			},
			want: []string{urlShapeOne},
		},
		{
			name: "a plaintext url off loopback is named by its position, the next one of the same field is not printed",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://localhost:4222", remoteURL}
			},
			want: []string{
				"natsjs.URLs: url 2 is not a loopback IP literal and needs TLS, use tls:// or set natsjs.TLSCAFile",
			},
		},
		{
			name: "a plaintext url off loopback after two loopback literals is named as url 3",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://[::1]:4222", remoteURL}
			},
			want: []string{
				"natsjs.URLs: url 3 is not a loopback IP literal and needs TLS, use tls:// or set natsjs.TLSCAFile",
			},
		},
		{
			name: "a creds file that does not exist",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.CredsFile = missingCredsFile
			},
			want: []string{"natsjs.CredsFile: " + filerefusal.Check(missingCredsFile).Error()},
		},
		{
			name: "credentials in a url are refused beside a missing creds file",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.CredsFile = missingCredsFile
				o.URLs = []string{"nats://faultline:" + secretMarker + "@10.0.0.1:4222"}
			},
			want: []string{
				"natsjs.CredsFile: " + filerefusal.Check(missingCredsFile).Error(),
				userinfoOne,
			},
		},
		{
			name: "an unparsable url fails closed",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{loopbackURL, "nats://%zz"}
			},
			want: []string{"natsjs.URLs: url 2 must be nats://host:port or tls://host:port"},
		},
		{
			name: "credentials in a url are refused and never echo",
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
			want: []string{"natsjs.URLs: url 2 repeats an earlier url"},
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
			args: func(t *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.TLSCAFile = tlstest.NewAuthority(t).CAFile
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
			want: []string{"natsjs.CredsFile: required, or set natsjs.TLSCertFile and natsjs.TLSKeyFile"},
		},
		{
			name: "a client certificate pair that does not load",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.CredsFile = ""
				o.TLSCertFile = missingCertFile
				o.TLSKeyFile = missingKeyFile
			},
			want: []string{"natsjs.TLSCertFile: invalid key pair: " + filerefusal.Check(missingCertFile).Error()},
		},
		{
			name: "creds do not excuse a client certificate pair that does not load",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSCertFile = missingCertFile
				o.TLSKeyFile = missingKeyFile
			},
			want: []string{"natsjs.TLSCertFile: invalid key pair: " + filerefusal.Check(missingCertFile).Error()},
		},
		{
			name: "a client key that does not exist is named on the key field",
			args: func(t *testing.T, o *natsjs.ConnOptions) {
				o.TLSCertFile = tlstest.NewAuthority(t).Issue(t, clientName, x509.ExtKeyUsageClientAuth).CertFile
				o.TLSKeyFile = missingKeyFile
			},
			want: []string{"natsjs.TLSKeyFile: invalid key pair: " + filerefusal.Check(missingKeyFile).Error()},
		},
		{
			name: "a client certificate without its key renders as the config check does",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSCertFile = "client.pem"
			},
			want: []string{"natsjs.TLSKeyFile: required with natsjs.TLSCertFile"},
		},
		{
			name: "a client key without its certificate renders as the config check does",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.TLSKeyFile = "client-key.pem"
			},
			want: []string{"natsjs.TLSCertFile: required with natsjs.TLSKeyFile"},
		},
		{
			name: "a name that is no DNS label",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.Name = "Ingester_A"
			},
			want: []string{`natsjs.Name: "Ingester_A" is not a DNS label of at most 63 bytes`},
		},
		{
			name: "a name of a lowercase label",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.Name = "ingester-7f9c"
			},
		},
		{
			name: "no urls",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = nil
			},
			want: []string{"natsjs.URLs: must be set"},
		},
		{
			name: "a negative connect timeout",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.ConnectTimeout = -10 * time.Second
			},
			want: []string{"natsjs.Timeouts: -10s must not be below 1s"},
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
			name: "a client key without its certificate hides the plaintext refusal the certificate would lift",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.TLSKeyFile = "client-key.pem"
			},
			want: []string{"natsjs.TLSCertFile: required with natsjs.TLSKeyFile"},
		},
		{
			name: "every rule broken at once",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{"nats://%zz"}
				o.Name = ""
				o.Clock = nil
				o.TLSKeyFile = "client-key.pem"
				o.ConnectTimeout = 0
			},
			want: []string{
				"natsjs.Name: must be set",
				"a clock is required",
				"natsjs.TLSCertFile: required with natsjs.TLSKeyFile",
				"natsjs.Timeouts: 0s must not be below 1s",
				"natsjs.URLs: url 1 must be nats://host:port or tls://host:port",
			},
		},
		{
			name: "a plaintext remote url next to every other broken rule but the client certificate",
			args: func(_ *testing.T, o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
				o.Name = ""
				o.Clock = nil
				o.ConnectTimeout = 0
			},
			want: []string{
				"natsjs.Name: must be set",
				"a clock is required",
				"natsjs.Timeouts: 0s must not be below 1s",
				"natsjs.URLs: url 1 is not a loopback IP literal and needs TLS, use tls:// or set natsjs.TLSCAFile",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsFor(t, []string{loopbackURL})
			tt.args(t, options)
			_, err := natsjs.NewConnSettings(options)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestACAFileThatIsADirectoryIsRefusedOnItsField(t *testing.T) {
	options := optionsFor(t, []string{remoteURL})
	options.TLSCAFile = t.TempDir()

	_, err := natsjs.NewConnSettings(options)

	want := []string{"natsjs.TLSCAFile: " + filerefusal.Check(options.TLSCAFile).Error()}
	if diff := cmp.Diff(want, fielderrtest.Render(err)); diff != "" {
		t.Errorf("leaves mismatch (-want +got):\n%s", diff)
	}
	if !errors.Is(err, fielderr.ErrConfig) {
		t.Errorf("NewConnSettings = %v, want a config refusal", err)
	}
}

func TestTheMissingIdentityIsNotPrintedBesideAClientFileThatFailed(t *testing.T) {
	errUnreadable := errors.New("unreadable")
	tests := []struct {
		name string
		args fielderr.Name
		want []string
	}{
		{
			name: "the certificate file failed",
			args: natsjs.FieldTLSCertFile,
			want: []string{"natsjs.TLSCertFile: unreadable"},
		},
		{
			name: "the key file failed",
			args: natsjs.FieldTLSKeyFile,
			want: []string{"natsjs.TLSKeyFile: unreadable"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsFor(t, []string{loopbackURL})
			options.CredsFile = ""
			_, err := natsjs.NewConnSettings(options)

			failed := &fielderr.UnmarkedError{
				Field: tt.args,
				Err:   errUnreadable,
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(errors.Join(failed, err))); diff != "" {
				t.Errorf("printed lines (-want +got):\n%s", diff)
			}
		})
	}
}
