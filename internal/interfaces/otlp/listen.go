package otlp

import (
	"crypto/tls"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	FieldAddress     fielderr.Name = "otlp.Address"
	FieldTLSCertFile fielderr.Name = "otlp.TLSCertFile"
	FieldTLSKeyFile  fielderr.Name = "otlp.TLSKeyFile"
)

func ValidateKeyPair(certFile, keyFile string) error {
	return fielderr.RequiredTogether(FieldTLSCertFile, certFile, FieldTLSKeyFile, keyFile)
}

func ValidateListen(address string, certificate *tls.Certificate) error {
	if certificate != nil || netaddr.LoopbackLiteral(address) {
		return nil
	}
	return &fielderr.Error{
		Field: FieldAddress,
		Err:   fmt.Errorf("%q %w,", address, netaddr.ErrNotLoopback),
		SetInstead: []fielderr.Name{
			FieldTLSCertFile,
			FieldTLSKeyFile,
		},
	}
}
