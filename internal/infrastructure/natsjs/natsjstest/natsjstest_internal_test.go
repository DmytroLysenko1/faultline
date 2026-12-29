package natsjstest

import (
	"errors"
	"slices"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
)

func TestLeaderOfEveryNodeTellsNoLeaderFromANodeLeftOut(t *testing.T) {
	group := Start(t, clusterNodes).Servers
	leader := slices.IndexFunc(group, leadsMetadata)
	if leader < 0 {
		t.Fatalf("no leader of %d nodes right after Start", clusterNodes)
	}
	followers := slices.Delete(slices.Clone(group), leader, leader+1)
	outsider := Start(t, 1).Servers
	tests := []struct {
		name    string
		args    []*server.Server
		wantErr error
	}{
		{
			name: "the leader counts every running node",
			args: group,
		},
		{
			name:    "no node leads",
			args:    followers,
			wantErr: errNoMetaLeader,
		},
		{
			name:    "a running node is not in the group of the leader",
			args:    slices.Concat(group, outsider),
			wantErr: errNodesLeftOut,
		},
		{
			name: "a single node with JetStream",
			args: outsider,
		},
		{
			name:    "a single node without JetStream",
			args:    []*server.Server{startedWithoutJetStream(t)},
			wantErr: errJetStreamDown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &Cluster{
				tb:      t,
				Servers: tt.args,
			}

			if err := cluster.leaderOfEveryNode(); !errors.Is(err, tt.wantErr) {
				t.Errorf("leaderOfEveryNode = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func startedWithoutJetStream(t *testing.T) *server.Server {
	t.Helper()
	cluster := &Cluster{
		tb: t,
	}
	t.Cleanup(cluster.stopAll)
	options := nodeOptions(t.TempDir(), 0)
	options.JetStream = false
	cluster.launch(0, options)
	cluster.awaitReady(0)
	return cluster.Servers[0]
}
