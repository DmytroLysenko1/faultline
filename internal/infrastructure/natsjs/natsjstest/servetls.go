package natsjstest

import (
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const tlsHandshakeSecond = 2

func ServeTLS(tb testing.TB, authority *tlstest.Authority, issued tlstest.Issued, verify bool) func(*server.Options) {
	tb.Helper()
	config, err := server.GenTLSConfig(&server.TLSConfigOpts{
		CertFile: issued.CertFile,
		KeyFile:  issued.KeyFile,
		CaFile:   authority.CAFile,
		Verify:   verify,
	})
	if err != nil {
		tb.Fatalf("server TLS: %v", err)
	}
	return func(options *server.Options) {
		options.TLS = true
		options.TLSVerify = verify
		options.TLSConfig = config
		options.TLSTimeout = tlsHandshakeSecond
	}
}
