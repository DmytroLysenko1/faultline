package otlp

import (
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	FieldAddress     fielderr.Name = "otlp.Address"
	FieldTLSCertFile fielderr.Name = "otlp.TLSCertFile"
	FieldTLSKeyFile  fielderr.Name = "otlp.TLSKeyFile"

	FieldRequestsPerSecond fielderr.Name = "otlp.RequestsPerSecond"
	FieldMaxConnections    fielderr.Name = "otlp.MaxConnections"
)

func ValidateAdmission(requestsPerSecond, maxConnections int) error {
	rate := fielderr.Counts(FieldRequestsPerSecond).Between(admission.MinRequestsPerSecond, MaxRequestsPerSecond)
	connections := fielderr.Counts(FieldMaxConnections).Between(connlimit.MinConnections, MaxMaxConnections)
	return errors.Join(rate.Check(requestsPerSecond), connections.Check(maxConnections))
}

type Listen struct {
	Address  netaddr.ListenAddress
	CertFile string
	KeyFile  string
}

func ListenCertificate(listen Listen) (*tls.Certificate, error) {
	if err := fielderr.RequiredTogether(FieldTLSCertFile, listen.CertFile, FieldTLSKeyFile, listen.KeyFile); err != nil {
		return nil, err
	}
	if listen.CertFile == "" {
		return nil, plaintextListen(listen.Address)
	}
	certificate, err := keypair.Load(keypair.Files{
		CertField: FieldTLSCertFile,
		KeyField:  FieldTLSKeyFile,
		CertFile:  listen.CertFile,
		KeyFile:   listen.KeyFile,
	})
	if err != nil {
		return nil, err
	}
	return &certificate, nil
}

func plaintextListen(address netaddr.ListenAddress) error {
	if address.Loopback() {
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
