package keypair

import (
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"os"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
)

var (
	ErrInvalid = errors.New("invalid key pair")
	errNoPEM   = errors.New("no PEM data in the file")
)

type Files struct {
	CertField fielderr.Name
	KeyField  fielderr.Name
	CertFile  string
	KeyFile   string
}

type readFunc func(path string) ([]byte, error)

func Load(files Files) (tls.Certificate, error) {
	return load(files, os.ReadFile)
}

func load(files Files, read readFunc) (tls.Certificate, error) {
	certificate, err := contents(files.CertField, files.CertFile, read)
	if err != nil {
		return tls.Certificate{}, err
	}
	key, err := contents(files.KeyField, files.KeyFile, read)
	if err != nil {
		return tls.Certificate{}, err
	}
	pair, err := tls.X509KeyPair(certificate, key)
	if err != nil {
		return tls.Certificate{}, refusal(files.CertField, err)
	}
	return pair, nil
}

func contents(field fielderr.Name, path string, read readFunc) ([]byte, error) {
	if err := filerefusal.Check(path); err != nil {
		return nil, refusal(field, err)
	}
	raw, err := read(path)
	if err != nil {
		return nil, refusal(field, err)
	}
	if block, _ := pem.Decode(raw); block == nil {
		return nil, refusal(field, errNoPEM)
	}
	return raw, nil
}

func refusal(field fielderr.Name, err error) error {
	return filerefusal.FieldRefusal(field, fmt.Errorf("%w: %w", ErrInvalid, err))
}
