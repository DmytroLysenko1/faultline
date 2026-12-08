package keypair

import (
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
)

var ErrInvalid = errors.New("invalid key pair")

type Files struct {
	CertField fielderr.Name
	KeyField  fielderr.Name
	CertFile  string
	KeyFile   string
}

type parseFunc func(certFile, keyFile string) (tls.Certificate, error)

func Load(files Files) (tls.Certificate, error) {
	return load(files, tls.LoadX509KeyPair)
}

func load(files Files, parse parseFunc) (tls.Certificate, error) {
	if err := refusal(files.CertField, filerefusal.Check(files.CertFile)); err != nil {
		return tls.Certificate{}, err
	}
	if err := refusal(files.KeyField, filerefusal.Check(files.KeyFile)); err != nil {
		return tls.Certificate{}, err
	}
	pair, err := parse(files.CertFile, files.KeyFile)
	if err != nil {
		return tls.Certificate{}, refusal(files.CertField, err)
	}
	return pair, nil
}

func refusal(field fielderr.Name, err error) error {
	if err == nil {
		return nil
	}
	return filerefusal.FieldRefusal(field, fmt.Errorf("%w: %w", ErrInvalid, err))
}
