package tokens

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	roleUser       = "role"
	rolePassword   = "role"
	probeRuns      = 10
	probedGrants   = 3
	probedAccount  = "TEAM"
	guardedBucketS = "$JS.API.STREAM."
	spareNodes     = 4
	spareNode      = spareNodes - 1
	nodeName       = "n%d"
)

var errGuardsUnanswered = errors.New("a guard got no answer yet")

func streamAPI(op string) string {
	return guardedBucketS + op + ".KV_ingest_tokens"
}

func roleGuardSubjects() []string {
	return []string{
		streamAPI("DELETE"),
		streamAPI("PURGE"),
		streamAPI("UPDATE"),
		streamAPI("CREATE"),
		streamAPI("RESTORE"),
		streamAPI("MSG.DELETE"),
		streamAPI("PEER.REMOVE"),
		streamAPI("PEER.EVACUATE"),
		streamAPI("LEADER.STEPDOWN"),
		streamAPI("CANCEL_MOVE"),
	}
}

func TestTheGuardsNameEveryWriteToTheBucket(t *testing.T) {
	unclustered := append(roleGuardSubjects(),
		"$KV.ingest_tokens.zz-probe",
		"$JS.API.STREAM.MSG.GET.KV_ingest_tokens",
		"$JS.API.>",
	)
	isolated := append(append([]string{}, unclustered...), "$JS.TOKENS.STREAM.MSG.GET.KV_ingest_tokens", "$JS.TOKENS.>")
	clustered := append(append([]string{}, unclustered...),
		"$JS.API.ACCOUNT.STREAM.MOVE.TEAM.KV_ingest_tokens",
		"$JS.API.ACCOUNT.STREAM.CANCEL_MOVE.TEAM.KV_ingest_tokens",
	)
	roleOnly := []string{
		"$JS.API.INFO",
		">",
		"_INBOX.>",
		"_INBOX.zz-probe.{i}",
		"_INBOX.zz-probe.{i}.t",
		"{inbox}.{i}",
		"$JS.API.STREAM.CREATE.zz-probe",
		"$JS.API.STREAM.UPDATE.zz-probe",
		"$JS.API.STREAM.DELETE.zz-probe",
		"$JS.API.STREAM.RESTORE.zz-probe",
		"$JS.API.STREAM.MSG.DELETE.zz-probe",
		"$JS.API.STREAM.PURGE.DLQ",
		"$SYS.REQ.ACCOUNT.PING.CONNZ",
		"$SYS.REQ.SERVER.PING.CONNZ",
	}
	tests := []struct {
		name string
		got  []string
		want []string
	}{
		{
			name: "role deny",
			got:  RoleDeny(),
			want: append(roleGuardSubjects(), "$KV.ingest_tokens.>", "$JS.API.ACCOUNT.>"),
		},
		{
			name: "command deny",
			got:  CommandDeny(),
			want: append(roleGuardSubjects()[4:], "$JS.API.ACCOUNT.>"),
		},
		{
			name: "targets on one node",
			got:  subjectsOf(GuardTargets(natsjs.ProbeScope{}, natsjs.LocalAPIPrefix)),
			want: unclustered,
		},
		{
			name: "targets read through the import",
			got:  subjectsOf(GuardTargets(natsjs.ProbeScope{}, IsolatedAPIPrefix)),
			want: isolated,
		},
		{
			name: "targets in a cluster",
			got: subjectsOf(GuardTargets(natsjs.ProbeScope{
				Account:   probedAccount,
				Clustered: true,
			}, natsjs.LocalAPIPrefix)),
			want: clustered,
		},
		{
			name: "role guards read through the import",
			got:  subjectsOf(RoleGuards(natsjs.ProbeScope{}, IsolatedAPIPrefix)),
			want: slices.Concat(isolated, roleOnly),
		},
		{
			name: "role guards in a cluster",
			got: subjectsOf(RoleGuards(natsjs.ProbeScope{
				Account:   probedAccount,
				Clustered: true,
			}, natsjs.LocalAPIPrefix)),
			want: slices.Concat(clustered, roleOnly),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.got); diff != "" {
				t.Errorf("subjects (-want +got):\n%s", diff)
			}
		})
	}
}

func subjectsOf(targets []natsjs.ProbeTarget) []string {
	subjects := make([]string, 0, len(targets))
	for i := range targets {
		subjects = append(subjects, targets[i].Subject)
	}
	return subjects
}

func probeGuards(t *testing.T, link *natsjs.Link) (natsjs.WriteProbe, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
	defer cancel()
	scope, err := natsjs.ScopeOf(ctx, link)
	if err != nil {
		t.Fatalf("ScopeOf: %v", err)
	}
	return natsjs.ProbeWriteDenied(ctx, link, GuardTargets(scope, natsjs.LocalAPIPrefix))
}

func TestARoleWithTheRoleDenyPassesTheProbe(t *testing.T) {
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(nodesName(nodes), func(t *testing.T) {
			cluster := natsjstest.Start(t, nodes, func(options *server.Options) {
				options.Users = []*server.User{
					{
						Username: roleUser,
						Password: rolePassword,
						Permissions: &server.Permissions{
							Publish: &server.SubjectPermission{
								Deny: RoleDeny(),
							},
							Subscribe: &server.SubjectPermission{
								Deny: natsjs.RoleSubDeny(),
							},
						},
					},
				}
			})
			conn := dial(t, roleURLs(cluster))

			probe, err := probeGuards(t, conn.Publish)

			if err != nil {
				t.Errorf("ProbeWriteDenied = %v, want every guard denied", err)
			}
			if diff := cmp.Diff(natsjs.WriteProbe{}, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func roleURLs(cluster *natsjstest.Cluster) []string {
	urls := make([]string, 0, len(cluster.URLs()))
	for _, url := range cluster.URLs() {
		urls = append(urls, "nats://"+roleUser+":"+rolePassword+"@"+strings.TrimPrefix(url, "nats://"))
	}
	return urls
}

type bucketSnapshot struct {
	Config      jetstream.StreamConfig
	State       jetstream.StreamState
	Keys        []string
	Leader      string
	LeaderSince *time.Time
	Replicas    []string
}

func (b *bed) snapshot(t *testing.T) bucketSnapshot {
	t.Helper()
	natsjstest.AwaitStreamLeader(t, b.js, StreamName)
	stream, err := b.js.Stream(t.Context(), StreamName)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	info, err := stream.Info(t.Context())
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	grants, err := b.store(t).List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	keys := make([]string, 0, len(grants))
	for _, id := range ids(grants) {
		keys = append(keys, keyOf(id))
	}
	return bucketSnapshot{
		Config:      info.Config,
		State:       info.State,
		Keys:        keys,
		Leader:      info.Cluster.Leader,
		LeaderSince: info.Cluster.LeaderSince,
		Replicas:    replicaNames(info.Cluster),
	}
}

func replicaNames(cluster *jetstream.ClusterInfo) []string {
	return slices.Sorted(slices.Values(lo.Map(cluster.Replicas, func(peer *jetstream.PeerInfo, _ int) string {
		return peer.Name
	})))
}

func TestProbingAnAllowingUserLeavesTheStreamIntact(t *testing.T) {
	tests := []struct {
		name     string
		nodes    int
		replicas int
		create   func(t *testing.T, b *bed, replicas int)
	}{
		{
			name:     "R1 on one node",
			nodes:    singleNode,
			replicas: singleNode,
			create:   createOnEveryNode,
		},
		{
			name:     "R1 in a cluster",
			nodes:    threeNodes,
			replicas: singleNode,
			create:   createOnEveryNode,
		},
		{
			name:     "R3 in a cluster with a spare node",
			nodes:    spareNodes,
			replicas: threeNodes,
			create:   createBesideASpare,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := startBed(t, tt.nodes)
			tt.create(t, b, tt.replicas)
			registerGrants(t, b)
			before := b.snapshot(t)
			want := slices.Sorted(slices.Values(subjectsOf(GuardTargets(natsjs.ProbeScope{
				Account:   "$G",
				Clustered: tt.nodes > singleNode,
			}, natsjs.LocalAPIPrefix))))

			for run := range probeRuns {
				if diff := cmp.Diff(want, openOnceAnswered(t, b.conn.Publish)); diff != "" {
					t.Fatalf("run %d: open guards (-want +got):\n%s", run, diff)
				}
			}

			if diff := cmp.Diff(before, b.snapshot(t)); diff != "" {
				t.Errorf("bucket after %d probes (-before +after):\n%s", probeRuns, diff)
			}
		})
	}
}

func createOnEveryNode(t *testing.T, b *bed, replicas int) {
	t.Helper()
	mustCreate(t, b.conn, replicas)
}

func createBesideASpare(t *testing.T, b *bed, replicas int) {
	t.Helper()
	b.cluster.Stop(spareNode)
	b.cluster.AwaitLeader()
	mustCreate(t, b.conn, replicas)
	b.cluster.Restart(spareNode)
	b.cluster.AwaitLeader()
	if diff := cmp.Diff(placedNodes(), hostsOf(b.snapshot(t))); diff != "" {
		t.Fatalf("bucket hosts (-want +got):\n%s", diff)
	}
}

func placedNodes() []string {
	return lo.Times(spareNode, func(node int) string {
		return fmt.Sprintf(nodeName, node)
	})
}

func hostsOf(snapshot bucketSnapshot) []string {
	return slices.Sorted(slices.Values(append([]string{snapshot.Leader}, snapshot.Replicas...)))
}

func openOnceAnswered(t *testing.T, link *natsjs.Link) []string {
	t.Helper()
	scope := scopeOf(t, link)
	pending := GuardTargets(scope, natsjs.LocalAPIPrefix)
	var open []string
	natsjstest.Eventually(t, "an answer to every guard", func(ctx context.Context) error {
		probe, _ := natsjs.ProbeWriteDenied(ctx, link, pending)
		open = append(open, probe.Open...)
		pending = lo.Filter(pending, func(target natsjs.ProbeTarget, _ int) bool {
			return slices.Contains(probe.Unresolved, target.Subject)
		})
		if len(pending) > 0 {
			return errGuardsUnanswered
		}
		return nil
	})
	return slices.Sorted(slices.Values(open))
}

func scopeOf(t *testing.T, link *natsjs.Link) natsjs.ProbeScope {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
	defer cancel()
	scope, err := natsjs.ScopeOf(ctx, link)
	if err != nil {
		t.Fatalf("ScopeOf: %v", err)
	}
	return scope
}

func registerGrants(t *testing.T, b *bed) {
	t.Helper()
	store := b.store(t)
	for seed := range probedGrants {
		grant := testGrant(t, byte(seed))
		if err := store.Register(t.Context(), &grant); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
}

func nodesName(nodes int) string {
	return map[int]string{
		singleNode: "one node",
		threeNodes: "three nodes",
	}[nodes]
}
