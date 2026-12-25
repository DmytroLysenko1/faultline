package natsjstest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	clusterNodes       = 3
	replySubjectPrefix = "_R_."
	testUser           = "bed-user"
	testPassword       = "bed-password"
)

func TestStartLeavesNoNodeThatDropsTheAnswersOfAnother(t *testing.T) {
	tests := []struct {
		name string
		args func(options *server.Options)
	}{
		{
			name: "a server without auth",
			args: func(*server.Options) {},
		},
		{
			name: "a server with its own users",
			args: withItsOwnUsers,
		},
		{
			name: "a server that knows its clients by name",
			args: WithAuth(NamedAuth{
				RightsOf: knownRights,
			}),
		},
		{
			name: "a server with one password",
			args: func(options *server.Options) {
				options.Username = testUser
				options.Password = testPassword
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := Start(t, clusterNodes, tt.args)

			for node := range clusterNodes {
				if got := answeredNeighbours(t, cluster.Servers[node]); got != clusterNodes-1 {
					t.Errorf("node %d can answer %d neighbours, want %d", node, got, clusterNodes-1)
				}
			}
		})
	}
}

func withItsOwnUsers(options *server.Options) {
	options.Users = []*server.User{
		{
			Username: testUser,
			Password: testPassword,
		},
	}
}

func answeredNeighbours(t *testing.T, running *server.Server) int {
	t.Helper()
	routes, err := running.Routez(&server.RoutezOptions{
		Subscriptions: true,
	})
	if err != nil {
		t.Fatalf("routes of %s: %v", running.Name(), err)
	}
	neighbours := map[string]struct{}{}
	for _, route := range routes.Routes {
		if slices.ContainsFunc(route.Subs, isReplySubject) {
			neighbours[route.RemoteName] = struct{}{}
		}
	}
	return len(neighbours)
}

func isReplySubject(subject string) bool {
	return strings.HasPrefix(subject, replySubjectPrefix)
}

func TestAnsweredByMissesAServerThatDoesNotRun(t *testing.T) {
	cluster := Start(t, clusterNodes)
	nc := JetStream(t, cluster.URLs()[0]).Conn()

	Eventually(t, "a wait that ends with every running server counted", func(ctx context.Context) error {
		err := answeredBy(ctx, nc, clusterNodes+1)
		if err == nil {
			t.Fatalf("answeredBy %d servers = nil, want an error: %d run", clusterNodes+1, clusterNodes)
		}
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "3 of 4 servers answered") {
			return err
		}
		return nil
	})
}

func TestCollectAnswersCountsServersNotAnswers(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr error
	}{
		{
			name: "two servers",
			args: []string{`{"server":{"name":"n0"}}`, `{"server":{"name":"n1"}}`},
		},
		{
			name:    "one server twice",
			args:    []string{`{"server":{"name":"n0"}}`, `{"server":{"name":"n0"}}`, `{"server":{}}`},
			wantErr: errUnnamedServer,
		},
		{
			name:    "an answer without a server name",
			args:    []string{`{"server":{"name":"n0"}}`, `{"server":{}}`},
			wantErr: errUnnamedServer,
		},
	}
	cluster := Start(t, 1)
	nc := JetStream(t, cluster.URLs()[0]).Conn()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inbox := nc.NewInbox()
			answers, err := nc.SubscribeSync(inbox)
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			for _, answer := range tt.args {
				if err := nc.Publish(inbox, []byte(answer)); err != nil {
					t.Fatalf("publish: %v", err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), SettleWithin)
			defer cancel()

			err = collectAnswers(ctx, answers, 2)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("collectAnswers = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestReadyNamesWhyANodeDidNotStart(t *testing.T) {
	tests := []struct {
		name    string
		args    func(options *server.Options)
		wantErr error
	}{
		{
			name: "a single node is ready",
			args: func(*server.Options) {},
		},
		{
			name: "a clustered node without routes reports that it stopped",
			args: func(options *server.Options) {
				joinCluster(options, porttest.Refused)
				options.Routes = nil
			},
			wantErr: errStartFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &Cluster{
				tb: t,
			}
			t.Cleanup(cluster.stopAll)
			options := nodeOptions(t.TempDir(), 0)
			tt.args(options)
			cluster.launch(0, options)

			err := cluster.ready(0)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ready = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
