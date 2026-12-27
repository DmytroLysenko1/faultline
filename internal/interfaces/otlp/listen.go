package otlp

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	DefaultAddress     = "127.0.0.1:4317"
	DefaultHTTPAddress = "127.0.0.1:4318"

	FieldAddress     fielderr.Name = "otlp.Address"
	FieldHTTPAddress fielderr.Name = "otlp.HTTPAddress"
	FieldTLSCertFile fielderr.Name = "otlp.TLSCertFile"
	FieldTLSKeyFile  fielderr.Name = "otlp.TLSKeyFile"

	FieldRequestsPerSecond  fielderr.Name = "otlp.RequestsPerSecond"
	FieldMaxConnections     fielderr.Name = "otlp.MaxConnections"
	FieldHTTPMaxConnections fielderr.Name = "otlp.HTTPMaxConnections"
)

type Listen struct {
	Address     netaddr.ListenAddress
	HTTPAddress netaddr.ListenAddress
	CertFile    string
	KeyFile     string
}

func (l *Listen) HTTPEnabled() bool {
	return l.HTTPAddress != netaddr.ListenAddress{}
}

func (l *Listen) Listeners() []netaddr.Listener {
	grpcPort := netaddr.Listener{
		Field:   FieldAddress,
		Address: l.Address,
	}
	if !l.HTTPEnabled() {
		return []netaddr.Listener{grpcPort}
	}
	return []netaddr.Listener{
		grpcPort,
		{
			Field:   FieldHTTPAddress,
			Address: l.HTTPAddress,
		},
	}
}

func (l *Listen) Distinct() error {
	return netaddr.Distinct(l.Listeners()...)
}

func (l *Listen) plaintext() error {
	return errors.Join(plaintextListen(FieldAddress, l.Address), l.httpPlaintext())
}

func (l *Listen) httpPlaintext() error {
	if !l.HTTPEnabled() {
		return nil
	}
	return plaintextListen(FieldHTTPAddress, l.HTTPAddress)
}

type IngestLimits struct {
	RequestsPerSecond  int
	MaxConnections     int
	HTTPMaxConnections int
}

func ValidateAdmission(limits IngestLimits, httpEnabled bool) error {
	rate := fielderr.Counts(FieldRequestsPerSecond).Between(admission.MinRequestsPerSecond, MaxRequestsPerSecond)
	refused := errors.Join(rate.Check(limits.RequestsPerSecond), connectionsWithin(FieldMaxConnections, limits.MaxConnections))
	if !httpEnabled {
		return refused
	}
	return errors.Join(refused, connectionsWithin(FieldHTTPMaxConnections, limits.HTTPMaxConnections))
}

func connectionsWithin(field fielderr.Name, maxConnections int) error {
	return fielderr.Counts(field).Between(connlimit.MinConnections, MaxMaxConnections).Check(maxConnections)
}

func ListenCertificate(listen *Listen) (*tls.Certificate, error) {
	if err := fielderr.RequiredTogether(FieldTLSCertFile, listen.CertFile, FieldTLSKeyFile, listen.KeyFile); err != nil {
		return nil, err
	}
	if listen.CertFile == "" {
		return nil, listen.plaintext()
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

func plaintextServed(field fielderr.Name, served net.Addr) error {
	address, err := netaddr.ParseListen(served.String())
	if err != nil {
		return &fielderr.Error{
			Field: field,
			Err:   fmt.Errorf("%q: %w", served, err),
		}
	}
	return plaintextListen(field, address)
}

func plaintextListen(field fielderr.Name, address netaddr.ListenAddress) error {
	if address.Loopback() {
		return nil
	}
	return &fielderr.Error{
		Field: field,
		Err:   fmt.Errorf("%q %w and needs TLS,", address, netaddr.ErrNotLoopback),
		SetInstead: []fielderr.Name{
			FieldTLSCertFile,
			FieldTLSKeyFile,
		},
	}
}
