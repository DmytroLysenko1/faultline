package keypair

import (
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrInvalid = errors.New("invalid key pair")

type Files struct {
	CertField fielderr.Name
	CertFile  string
	KeyFile   string
}

func Load(files Files) (tls.Certificate, error) {
	pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		return tls.Certificate{}, &fielderr.Error{
			Field: files.CertField,
			Err:   fmt.Errorf("%w: %w", ErrInvalid, err),
		}
	}
	return pair, nil
}
