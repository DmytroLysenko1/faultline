package natsjstest

import (
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

const (
	Inspector = "natsjstest-inspector"
	FakeJWT   = "a.b.c"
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
		Permissions: rights.permissions(),
	})
	return true
}

func (r Rights) permissions() *server.Permissions {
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
	user, err := nkeys.CreateUser()
	if err != nil {
		tb.Fatalf("create a user key: %v", err)
	}
	seed, err := user.Seed()
	if err != nil {
		tb.Fatalf("user seed: %v", err)
	}
	return []nats.Option{
		nats.Name(Inspector),
		nats.UserJWTAndSeed(FakeJWT, string(seed)),
	}
}
