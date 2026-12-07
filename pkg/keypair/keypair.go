package keypair

import (
	"cmp"
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
)

var ErrInvalid = errors.New("invalid key pair")

type Files struct {
	CertField fielderr.Name
	CertFile  string
	KeyFile   string
}

func Load(files Files) (tls.Certificate, error) {
	if err := cmp.Or(regularfile.Check(files.CertFile), regularfile.Check(files.KeyFile)); err != nil {
		return tls.Certificate{}, refusal(files, err)
	}
	pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		return tls.Certificate{}, refusal(files, err)
	}
	return pair, nil
}

func refusal(files Files, err error) error {
	return regularfile.FieldRefusal(files.CertField, fmt.Errorf("%w: %w", ErrInvalid, err))
}
