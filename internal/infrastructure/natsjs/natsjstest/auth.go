package natsjstest

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

const (
	Inspector     = "natsjstest-inspector"
	FakeJWT       = "a.b.c"
	credsFileName = "faultline.creds"
	credsFileMode = 0o600
	credsTemplate = "-----BEGIN NATS USER JWT-----\n%s\n------END NATS USER JWT------\n\n" +
		"-----BEGIN USER NKEY SEED-----\n%s\n------END USER NKEY SEED------\n"
)

type Rights struct {
	PublishDeny    []string
	SubscribeAllow []string
	SubscribeDeny  []string
}

type NamedAuth struct {
	RightsOf func(clientName string) (Rights, bool)
}

func (a NamedAuth) Check(client server.ClientAuthentication) bool {
	options := client.GetOpts()
	if options.Sig == "" {
		return false
	}
	if options.Name == Inspector {
		client.RegisterUser(&server.User{
			Username: Inspector,
		})
		return true
	}
	rights, known := a.RightsOf(options.Name)
	if !known {
		return false
	}
	client.RegisterUser(&server.User{
		Username:    options.Name,
		Permissions: rights.Permissions(),
	})
	return true
}

func (r Rights) Permissions() *server.Permissions {
	return &server.Permissions{
		Publish: &server.SubjectPermission{
			Deny: r.PublishDeny,
		},
		Subscribe: &server.SubjectPermission{
			Allow: r.SubscribeAllow,
			Deny:  r.SubscribeDeny,
		},
	}
}

func WithAuth(auth NamedAuth) func(*server.Options) {
	return func(options *server.Options) {
		options.CustomClientAuthentication = auth
	}
}

func InspectorIdentity(tb testing.TB) []nats.Option {
	tb.Helper()
	return []nats.Option{
		nats.Name(Inspector),
		nats.UserJWTAndSeed(FakeJWT, string(userSeed(tb))),
	}
}

func WriteCreds(tb testing.TB) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), credsFileName)
	if err := os.WriteFile(path, fmt.Appendf(nil, credsTemplate, FakeJWT, userSeed(tb)), credsFileMode); err != nil {
		tb.Fatalf("write creds: %v", err)
	}
	return path
}

func userSeed(tb testing.TB) []byte {
	tb.Helper()
	user, err := nkeys.CreateUser()
	if err != nil {
		tb.Fatalf("create a user key: %v", err)
	}
	seed, err := user.Seed()
	if err != nil {
		tb.Fatalf("user seed: %v", err)
	}
	return seed
}
