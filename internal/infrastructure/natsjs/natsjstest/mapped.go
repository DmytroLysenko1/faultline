package natsjstest

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/url"
	"slices"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	mappedServerName = "nats"
	mappedNode       = 1
	subjectPrefix    = "CN="
	UserInfoSubject  = "$SYS.REQ.USER.INFO"
	clientVerified   = true
)

type Mapped struct {
	Authority *tlstest.Authority
	Server    tlstest.Issued
}

type MappedUser struct {
	CommonName string
	Subject    string
	Rights     Rights
}

func (u MappedUser) username() string {
	if u.Subject != "" {
		return u.Subject
	}
	return SubjectName(u.CommonName)
}

func NewMapped(tb testing.TB) *Mapped {
	tb.Helper()
	authority := tlstest.NewAuthority(tb)
	return &Mapped{
		Authority: authority,
		Server:    authority.Issue(tb, mappedServerName, x509.ExtKeyUsageServerAuth),
	}
}

func (m *Mapped) Start(tb testing.TB, verify bool, configure ...func(*server.Options)) string {
	tb.Helper()
	serve := append([]func(*server.Options){ServeTLS(tb, m.Authority, m.Server, verify)}, configure...)
	return Start(tb, mappedNode, serve...).URLs()[0]
}

func (m *Mapped) StartWithoutJetStream(tb testing.TB, configure ...func(*server.Options)) string {
	tb.Helper()
	serve := append([]func(*server.Options){ServeTLS(tb, m.Authority, m.Server, clientVerified)}, configure...)
	return StartWithoutJetStream(tb, serve...)
}

func (m *Mapped) Client(tb testing.TB, commonName string) tlstest.Issued {
	tb.Helper()
	return m.Authority.IssueFor(tb, tlstest.Request{
		Subject: pkix.Name{
			CommonName: commonName,
		},
		Usage: x509.ExtKeyUsageClientAuth,
	})
}

func Leaf(tb testing.TB, issued tlstest.Issued) *x509.Certificate {
	tb.Helper()
	pair, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		tb.Fatalf("load %s: %v", issued.CertFile, err)
	}
	return pair.Leaf
}

func SubjectName(commonName string) string {
	return subjectPrefix + commonName
}

func MappedUsers(users ...MappedUser) func(*server.Options) {
	return func(options *server.Options) {
		options.TLSMap = true
		for _, user := range users {
			options.Users = append(options.Users, &server.User{
				Username:    user.username(),
				Permissions: user.Rights.Permissions(),
			})
		}
	}
}

func UserInfoDeniedFor(commonName string) func(*server.Options) {
	return func(options *server.Options) {
		at := slices.IndexFunc(options.Users, func(user *server.User) bool {
			return user.Username == SubjectName(commonName)
		})
		publish := options.Users[at].Permissions.Publish
		publish.Deny = slices.Concat(publish.Deny, []string{UserInfoSubject})
	}
}

func HostPort(tb testing.TB, raw string) string {
	tb.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		tb.Fatalf("parse %s: %v", raw, err)
	}
	return parsed.Host
}
