package natsjstest

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

const (
	knownName      = "ingester-test-publish"
	unknownName    = "stranger-test-publish"
	forbiddenWrite = "forbidden.write"
	forbiddenAll   = "forbidden.>"
	allowedWrite   = "allowed.write"
	authWait       = requestWait
)

func knownRights(clientName string) (Rights, bool) {
	if clientName != knownName {
		return Rights{}, false
	}
	return Rights{
		PublishDeny: []string{forbiddenAll},
	}, true
}

func identity(t *testing.T, name string) []nats.Option {
	t.Helper()
	return append(InspectorIdentity(t), nats.Name(name))
}

type admission struct {
	Admitted       bool
	ForbiddenWrite bool
}

func admitted(t *testing.T, url string, options []nats.Option) admission {
	t.Helper()
	failures := make(chan error, 1)
	options = append(options, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case failures <- err:
		default:
		}
	}))
	conn, err := nats.Connect(url, options...)
	if errors.Is(err, nats.ErrAuthorization) {
		return admission{}
	}
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()
	if err := conn.Publish(forbiddenWrite, nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := conn.FlushTimeout(authWait); err != nil {
		t.Fatalf("flush: %v", err)
	}
	select {
	case err := <-failures:
		return admission{
			Admitted:       true,
			ForbiddenWrite: !errors.Is(err, nats.ErrPermissionViolation),
		}
	case <-time.After(authWait):
		return admission{
			Admitted:       true,
			ForbiddenWrite: true,
		}
	}
}

func TestNamedAuthAdmitsOnlyKnownNamesWithCredsAndEnforcesTheirRights(t *testing.T) {
	cluster := Start(t, oneNode, WithAuth(NamedAuth{
		RightsOf: knownRights,
	}))
	url := cluster.URLs()[0]
	tests := []struct {
		name string
		args func(t *testing.T) []nats.Option
		want admission
	}{
		{
			name: "a known name with creds gets its deny list",
			args: func(t *testing.T) []nats.Option {
				t.Helper()
				return identity(t, knownName)
			},
			want: admission{
				Admitted: true,
			},
		},
		{
			name: "an unknown name with creds is refused",
			args: func(t *testing.T) []nats.Option {
				t.Helper()
				return identity(t, unknownName)
			},
		},
		{
			name: "a known name without creds is refused",
			args: func(*testing.T) []nats.Option {
				return []nats.Option{nats.Name(knownName)}
			},
		},
		{
			name: "an anonymous client is refused",
			args: func(*testing.T) []nats.Option {
				return nil
			},
		},
		{
			name: "the inspector with creds has every right",
			args: func(t *testing.T) []nats.Option {
				t.Helper()
				return InspectorIdentity(t)
			},
			want: admission{
				Admitted:       true,
				ForbiddenWrite: true,
			},
		},
		{
			name: "the inspector without creds is refused",
			args: func(*testing.T) []nats.Option {
				return []nats.Option{nats.Name(Inspector)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := admitted(t, url, tt.args(t))

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("admission (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAdmitInspectorKnowsWhichClusterItCannotEnter(t *testing.T) {
	tests := []struct {
		name    string
		args    *server.Options
		want    bool
		wantErr error
	}{
		{
			name: "no auth",
			args: &server.Options{},
		},
		{
			name: "trusted operators are left out",
			args: &server.Options{
				TrustedOperators: []*jwt.OperatorClaims{
					{},
				},
			},
			want: true,
		},
		{
			name: "an nkey is refused",
			args: &server.Options{
				Nkeys: []*server.NkeyUser{
					{},
				},
			},
			wantErr: errNkeyLogin,
		},
		{
			name: "a token is refused",
			args: &server.Options{
				Authorization: testPassword,
			},
			wantErr: errTokenLogin,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := admitInspector(t, tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("admitInspector = %v, want %v", err, tt.wantErr)
			}
			if got.leftOut != tt.want {
				t.Errorf("left out = %t, want %t", got.leftOut, tt.want)
			}
		})
	}
}

func TestJetStreamEntersAClusterWithItsOwnUsers(t *testing.T) {
	cluster := Start(t, clusterNodes, withItsOwnUsers)

	js := JetStream(t, cluster.URLs()[0])

	if _, err := js.AccountInfo(t.Context()); err != nil {
		t.Errorf("AccountInfo: %v", err)
	}
}
