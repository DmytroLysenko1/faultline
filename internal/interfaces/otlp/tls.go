package otlp

import (
	"crypto/tls"
	"errors"
	"fmt"
)

var errNoHTTP2 = errors.New("the client did not negotiate h2 over ALPN")

type applicationProtocol string

const (
	http2Protocol applicationProtocol = "h2"
	http1Protocol applicationProtocol = "http/1.1"
)

func (p applicationProtocol) String() string {
	return string(p)
}

func baseTLS(certificate *tls.Certificate) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{*certificate},
		MinVersion:   tls.VersionTLS13,
	}
}

func grpcTLS(certificate *tls.Certificate) *tls.Config {
	config := baseTLS(certificate)
	config.NextProtos = []string{http2Protocol.String()}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return requireHTTP2(state.NegotiatedProtocol)
	}
	return config
}

func httpTLS(certificate *tls.Certificate) *tls.Config {
	config := baseTLS(certificate)
	config.NextProtos = []string{http1Protocol.String()}
	return config
}

func requireHTTP2(negotiated string) error {
	if negotiated != http2Protocol.String() {
		return fmt.Errorf("%q: %w", negotiated, errNoHTTP2)
	}
	return nil
}
