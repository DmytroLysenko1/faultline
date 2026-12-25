package natsjstest

import (
	"errors"
	"fmt"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	Inspector         = "natsjstest-inspector"
	FakeJWT           = "a.b.c"
	inspectorPassword = "inspector-password"
	credsFileName     = "faultline.creds"
	credsTemplate     = "-----BEGIN NATS USER JWT-----\n%s\n------END NATS USER JWT------\n\n" +
		"-----BEGIN USER NKEY SEED-----\n%s\n------END USER NKEY SEED------\n"
)

var (
	errNkeyLogin  = errors.New("the inspector of a cluster cannot log in with an nkey")
	errTokenLogin = errors.New("the inspector of a cluster cannot log in with a token")
)

type inspector struct {
	login   []nats.Option
	leftOut bool
}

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
		nats.UserInfo(Inspector, inspectorPassword),
	}
}

func admitInspector(tb testing.TB, options *server.Options) (inspector, error) {
	tb.Helper()
	switch {
	case options.CustomClientAuthentication != nil:
		return inspector{
			login: InspectorIdentity(tb),
		}, nil
	case len(options.TrustedOperators) > 0:
		return inspector{
			leftOut: true,
		}, nil
	case len(options.Users) > 0:
		options.Users = append(options.Users, &server.User{
			Username: Inspector,
			Password: inspectorPassword,
		})
		return inspector{
			login: InspectorIdentity(tb),
		}, nil
	}
	return passwordLogin(options)
}

func passwordLogin(options *server.Options) (inspector, error) {
	switch {
	case len(options.Nkeys) > 0:
		return inspector{}, errNkeyLogin
	case options.Authorization != "":
		return inspector{}, errTokenLogin
	}
	return inspector{
		login: []nats.Option{
			nats.UserInfo(options.Username, options.Password),
		},
	}, nil
}

func WriteCreds(tb testing.TB) string {
	tb.Helper()
	return filetest.Write(tb, credsFileName, fmt.Appendf(nil, credsTemplate, FakeJWT, userSeed(tb)))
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
