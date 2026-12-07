package keypair_test

import (
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const fieldCertFile fielderr.Name = "owner.CertFile"

const (
	issuedName  = "served"
	missingFile = "missing.pem"
)

type loaded struct {
	Subject  string
	Refusals []string
}

func TestAKeyPairLoadsOrIsRefusedOnItsCertificateField(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth)
	garbage := tlstest.GarbagePEM(t)
	missing := filepath.Join(t.TempDir(), missingFile)
	tests := []struct {
		name    string
		args    keypair.Files
		want    loaded
		wantErr error
	}{
		{
			name: "a readable pair",
			args: keypair.Files{
				CertField: fieldCertFile,
				CertFile:  issued.CertFile,
				KeyFile:   issued.KeyFile,
			},
			want: loaded{
				Subject: issuedName,
			},
		},
		{
			name: "a pair without pem data",
			args: keypair.Files{
				CertField: fieldCertFile,
				CertFile:  garbage,
				KeyFile:   garbage,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: tls: failed to find any PEM data in certificate input"},
			},
			wantErr: keypair.ErrInvalid,
		},
		{
			name: "a certificate with the key of another pair",
			args: keypair.Files{
				CertField: fieldCertFile,
				CertFile:  issued.CertFile,
				KeyFile:   tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth).KeyFile,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: tls: private key does not match public key"},
			},
			wantErr: keypair.ErrInvalid,
		},
		{
			name: "a certificate file that does not exist",
			args: keypair.Files{
				CertField: fieldCertFile,
				CertFile:  missing,
				KeyFile:   issued.KeyFile,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: open " + missing + ": no such file or directory"},
			},
			wantErr: os.ErrNotExist,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pair, err := keypair.Load(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Load = %v, want %v", err, tt.wantErr)
			}
			if (err != nil) != errors.Is(err, keypair.ErrInvalid) || (err != nil) != errors.Is(err, fielderr.ErrConfig) {
				t.Errorf("Load = %v, want every refusal an invalid pair and a config refusal", err)
			}
			got := loaded{
				Refusals: fielderrtest.Render(err),
			}
			if pair.Leaf != nil {
				got.Subject = pair.Leaf.Subject.CommonName
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Load mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
