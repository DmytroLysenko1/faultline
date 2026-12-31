package keypair

import (
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	fieldCertFile fielderr.Name = "owner.CertFile"
	fieldKeyFile  fielderr.Name = "owner.KeyFile"
)

const (
	issuedName  = "served"
	missingFile = "missing.pem"
	emptyFile   = "empty.pem"
)

type loaded struct {
	Subject  string
	Refusals []string
	Config   bool
}

func TestAKeyPairLoadsOrIsRefusedOnTheFieldOfTheFileThatFailed(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth)
	garbage := tlstest.GarbagePEM(t)
	missing := filepath.Join(t.TempDir(), missingFile)
	directory := t.TempDir()
	loop := filetest.Loop(t)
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
				Refusals: []string{"owner.CertFile: invalid key pair: no PEM data in the file"},
				Config:   true,
			},
			wantErr: errNoPEM,
		},
		{
			name: "a key file without pem data",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   garbage,
			},
			want: loaded{
				Refusals: []string{"owner.KeyFile: invalid key pair: no PEM data in the file"},
				Config:   true,
			},
			wantErr: errNoPEM,
		},
		{
			name: "an empty key file",
			args: Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   filetest.Write(t, emptyFile, nil),
			},
			want: loaded{
				Refusals: []string{"owner.KeyFile: invalid key pair: no PEM data in the file"},
				Config:   true,
			},
			wantErr: errNoPEM,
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
				Refusals: []string{"owner.CertFile: invalid key pair: " + filerefusal.Check(missing).Error()},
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
				Refusals: []string{"owner.KeyFile: invalid key pair: " + filerefusal.Check(directory).Error()},
				Config:   true,
			},
			wantErr: filerefusal.ErrNotRegular,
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
				Refusals: []string{"owner.CertFile: invalid key pair: " + filerefusal.Check(missing).Error()},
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
				Refusals: []string{"owner.CertFile: invalid key pair: " + filerefusal.Check(loop).Error()},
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

func TestAKeyThatMayNotBeReadIsRefusedOnTheFieldOfTheKey(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth)
	filetest.Unreadable(t, issued.KeyFile)

	_, err := Load(Files{
		CertField: fieldCertFile,
		KeyField:  fieldKeyFile,
		CertFile:  issued.CertFile,
		KeyFile:   issued.KeyFile,
	})

	if !errors.Is(err, os.ErrPermission) || !errors.Is(err, ErrInvalid) || !errors.Is(err, fielderr.ErrConfig) {
		t.Fatalf("Load = %v, want %v as a refused pair", err, os.ErrPermission)
	}
	want := []string{"owner.KeyFile: invalid key pair: open " + issued.KeyFile + ": permission denied"}
	if diff := cmp.Diff(want, fielderrtest.Render(err)); diff != "" {
		t.Errorf("unreadable key (-want +got):\n%s", diff)
	}
}

func TestAFileTheSystemFailsToReadIsNoConfigRefusal(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, issuedName, x509.ExtKeyUsageServerAuth)
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "the certificate",
			args: issued.CertFile,
			want: "owner.CertFile: invalid key pair: read " + issued.CertFile + ": input/output error",
		},
		{
			name: "the key",
			args: issued.KeyFile,
			want: "owner.KeyFile: invalid key pair: read " + issued.KeyFile + ": input/output error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(Files{
				CertField: fieldCertFile,
				KeyField:  fieldKeyFile,
				CertFile:  issued.CertFile,
				KeyFile:   issued.KeyFile,
			}, func(path string) ([]byte, error) {
				if path == tt.args {
					return nil, filetest.SystemFailure(filetest.ReadOp, path)
				}
				return os.ReadFile(path)
			})

			if !errors.Is(err, syscall.EIO) || !errors.Is(err, ErrInvalid) || errors.Is(err, fielderr.ErrConfig) {
				t.Fatalf("load = %v, want %v as an invalid pair and no refusal of the config", err, syscall.EIO)
			}
			if diff := cmp.Diff([]string{tt.want}, fielderrtest.Render(err)); diff != "" {
				t.Errorf("system failure (-want +got):\n%s", diff)
			}
		})
	}
}
