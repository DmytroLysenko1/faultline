package natsjs_test

import (
	"crypto/x509"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	clientName           = "ingester"
	certificateRequired  = "certificate required"
	closedAfterHandshake = "connection closed by remote after TLS handshake"
)

type mutualTLSDial struct {
	Connected           bool
	CertificateRequired bool
}

func TestNATSMutualTLS(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, serverName, x509.ExtKeyUsageServerAuth)
	client := authority.Issue(t, clientName, x509.ExtKeyUsageClientAuth)
	cluster := natsjstest.Start(t, singleNode, natsjstest.ServeTLS(t, authority, issued, true))
	address := "tls://" + natsjstest.HostPort(t, cluster.URLs()[0])
	tests := []struct {
		name string
		args tlstest.Issued
		want mutualTLSDial
	}{
		{
			name: "verify true refuses a link without a client certificate",
			want: mutualTLSDial{
				CertificateRequired: true,
			},
		},
		{
			name: "the client certificate from the environment connects",
			args: client,
			want: mutualTLSDial{
				Connected: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := quickOptions(t, address)
			options.TLSCAFile = authority.CAFile
			options.TLSCertFile = tt.args.CertFile
			options.TLSKeyFile = tt.args.KeyFile

			conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))

			got := mutualTLSDial{
				Connected:           err == nil,
				CertificateRequired: refusedForCertificate(err),
			}
			if conn != nil {
				natsunittest.Close(t, conn)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("dial (-want +got):\n%s; err = %v", diff, err)
			}
		})
	}
}

func refusedForCertificate(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(err.Error(), certificateRequired) {
		return true
	}
	return errors.Is(err, nats.ErrTLS) && strings.Contains(err.Error(), closedAfterHandshake)
}
