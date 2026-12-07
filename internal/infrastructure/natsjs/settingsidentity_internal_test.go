package natsjs

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	identityRole    = "processor"
	identitySubject = "CN=processor"
	identityCreds   = "role.creds"
	identityConnect = time.Second
)

func TestTheIdentityIsTheCertificateOnlyWithoutCreds(t *testing.T) {
	role := tlstest.NewAuthority(t).IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName: identityRole,
		},
		Usage: x509.ExtKeyUsageClientAuth,
	})
	type args struct {
		credsFile string
		client    tlstest.Issued
	}
	tests := []struct {
		name string
		args args
		want Identity
	}{
		{
			name: "creds alone",
			args: args{
				credsFile: identityCreds,
			},
		},
		{
			name: "creds beside a client certificate",
			args: args{
				credsFile: identityCreds,
				client:    role,
			},
		},
		{
			name: "a client certificate alone",
			args: args{
				client: role,
			},
			want: Identity{
				CertificateNames: []string{identitySubject},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			settings, err := NewConnSettings(&ConnOptions{
				URLs:           []string{firstURL},
				Name:           "identity",
				Clock:          wallclock.System{},
				ConnectTimeout: identityConnect,
				CredsFile:      tt.args.credsFile,
				TLSCertFile:    tt.args.client.CertFile,
				TLSKeyFile:     tt.args.client.KeyFile,
			})
			if err != nil {
				t.Fatalf("NewConnSettings: %v", err)
			}

			if diff := cmp.Diff(tt.want, settings.options.Identity); diff != "" {
				t.Errorf("identity (-want +got):\n%s", diff)
			}
		})
	}
}
