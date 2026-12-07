package keypair

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	fieldCertFile fielderr.Name = "owner.CertFile"
	fieldKeyFile  fielderr.Name = "owner.KeyFile"
)

const (
	issuedName  = "served"
	missingFile = "missing.pem"
	readOp      = "read"
	pemName     = "pair.pem"
)

type loaded struct {
	Subject  string
	Refusals []string
	Config   bool
}

func TestAKeyPairLoadsOrIsRefusedOnItsCertificateField(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth)
	garbage := tlstest.GarbagePEM(t)
	missing := filepath.Join(t.TempDir(), missingFile)
	directory := t.TempDir()
	loop := filepath.Join(t.TempDir(), missingFile)
	regularfiletest.LinkAt(t, loop, loop)
	tests := []struct {
		name    string
		args    Files
		want    loaded
		wantErr error
	}{
		{
			name: "a readable pair",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   issued.KeyFile,
			},
			want: loaded{
				Subject: issuedName,
			},
		},
		{
			name: "a pair without pem data",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  garbage,
				KeyFile:   garbage,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: tls: failed to find any PEM data in certificate input"},
				Config:   true,
			},
			wantErr: ErrInvalid,
		},
		{
			name: "a certificate with the key of another pair",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth).KeyFile,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: tls: private key does not match public key"},
				Config:   true,
			},
			wantErr: ErrInvalid,
		},
		{
			name: "a certificate file that does not exist",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  missing,
				KeyFile:   issued.KeyFile,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: stat " + missing + ": no such file or directory"},
				Config:   true,
			},
			wantErr: os.ErrNotExist,
		},
		{
			name: "a key file that is a directory",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   directory,
			},
			want: loaded{
				Refusals: []string{"owner.KeyFile: invalid key pair: stat " + directory + ": not a regular file (d---------)"},
				Config:   true,
			},
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name: "a missing certificate and a key directory name the certificate",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  missing,
				KeyFile:   directory,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: stat " + missing + ": no such file or directory"},
				Config:   true,
			},
			wantErr: os.ErrNotExist,
		},
		{
			name: "a certificate link that points at itself",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  loop,
				KeyFile:   issued.KeyFile,
			},
			want: loaded{
				Refusals: []string{"owner.CertFile: invalid key pair: stat " + loop + ": too many levels of symbolic links"},
				Config:   true,
			},
			wantErr: syscall.ELOOP,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pair, err := Load(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Load = %v, want %v", err, tt.wantErr)
			}
			if (err != nil) != errors.Is(err, ErrInvalid) {
				t.Errorf("Load = %v, want every failure an invalid pair", err)
			}
			got := loaded{
				Refusals: fielderrtest.Render(err),
				Config:   errors.Is(err, fielderr.ErrConfig),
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

func TestAPairTheSystemFailsToReadIsNoConfigRefusal(t *testing.T) {
	path := regularfiletest.Write(t, pemName, nil)
	files := Files{
		CertField: fieldCertFile,
		KeyField:  fieldKeyFile,
		CertFile:  path,
		KeyFile:   path,
	}

	_, err := load(files, func(certFile, _ string) (tls.Certificate, error) {
		return tls.Certificate{}, regularfiletest.SystemFailure(readOp, certFile)
	})

	if !errors.Is(err, syscall.EIO) || !errors.Is(err, ErrInvalid) {
		t.Fatalf("load = %v, want %v as an invalid pair", err, syscall.EIO)
	}
	got := []any{
		errors.Is(err, fielderr.ErrConfig),
		fielderrtest.Render(err),
	}
	want := []any{
		false,
		[]string{"owner.CertFile: invalid key pair: read " + path + ": input/output error"},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("system failure (-want +got):\n%s", diff)
	}
}
