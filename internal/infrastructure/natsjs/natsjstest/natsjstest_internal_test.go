package natsjstest

import (
	"errors"
	"slices"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type readiness struct {
	name     string
	args     []*server.Server
	wantErr  error
	wantText string
}

func TestLeaderOfEveryNodeSaysHowTheGroupDiffersFromTheRunningNodes(t *testing.T) {
	group := Start(t, clusterNodes).Servers
	leader := slices.IndexFunc(group, leadsMetadata)
	if leader < 0 {
		t.Fatalf("no leader of %d nodes right after Start", clusterNodes)
	}
	follower := (leader + 1) % clusterNodes
	withoutFollower := slices.Delete(slices.Clone(group), follower, follower+1)
	outsider := startedWithoutJetStream(t)
	behind := neverHadALeader(t)
	leaderCounts := "the metadata leader does not count as many nodes as run: " + group[leader].Name() + " counts [n0 n1 n2]"

	assertReadiness(t, []readiness{
		{
			name: "the leader counts every running node",
			args: group,
		},
		{
			name:     "a running node is not in the group of the leader",
			args:     slices.Concat(group, outsider),
			wantErr:  errCountDiffers,
			wantText: leaderCounts + ", 4 running",
		},
		{
			name:     "the leader counts a node that does not run",
			args:     withoutFollower,
			wantErr:  errCountDiffers,
			wantText: leaderCounts + ", 2 running",
		},
		{
			name:     "a running node does not have the log of the leader",
			args:     slices.Concat(withoutFollower, behind),
			wantErr:  errNodeBehind,
			wantText: "a node has not caught up with the metadata leader: behind",
		},
	})
}

func TestLeaderOfEveryNodeWithoutACluster(t *testing.T) {
	withoutJetStream := startedWithoutJetStream(t)

	assertReadiness(t, []readiness{
		{
			name:     "no node leads",
			args:     slices.Concat(withoutJetStream, withoutJetStream),
			wantErr:  errNoMetaLeader,
			wantText: "no running server leads the metadata group",
		},
		{
			name: "a single node with JetStream",
			args: Start(t, 1).Servers,
		},
		{
			name:     "a single node without JetStream",
			args:     withoutJetStream,
			wantErr:  errJetStreamDown,
			wantText: "JetStream is not enabled",
		},
	})
}

func assertReadiness(t *testing.T, tests []readiness) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &Cluster{
				tb:      t,
				Servers: tt.args,
			}

			err := cluster.leaderOfEveryNode()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("leaderOfEveryNode = %v, want %v", err, tt.wantErr)
			}
			if err != nil && err.Error() != tt.wantText {
				t.Errorf("leaderOfEveryNode says %q, want %q", err, tt.wantText)
			}
		})
	}
}

func startedWithoutJetStream(t *testing.T) []*server.Server {
	t.Helper()
	cluster := launched(t, func(options *server.Options) {
		options.JetStream = false
	})
	cluster.awaitReady(0)
	return cluster.Servers
}

func neverHadALeader(t *testing.T) []*server.Server {
	t.Helper()
	cluster := launched(t, func(options *server.Options) {
		joinCluster(options, porttest.Refused)
		options.ServerName = "behind"
	})
	cluster.awaitReady(0)
	return cluster.Servers
}

func launched(t *testing.T, change func(options *server.Options)) *Cluster {
	t.Helper()
	cluster := &Cluster{
		tb: t,
	}
	t.Cleanup(cluster.stopAll)
	options := nodeOptions(t.TempDir(), 0)
	change(options)
	cluster.launch(0, options)
	return cluster
}
