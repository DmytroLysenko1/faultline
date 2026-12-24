package topology_test

import (
	"math/rand/v2"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
)

type snapshotTotals struct {
	Calls  uint64
	Served uint64
}

func TestASnapshotSumsTheCallsOfItsEdgesAndTheServedOfItsNodes(t *testing.T) {
	tests := []struct {
		name string
		args *topology.Snapshot
		want snapshotTotals
	}{
		{
			name: "an empty snapshot",
			args: &topology.Snapshot{},
			want: snapshotTotals{},
		},
		{
			name: "two edges and two nodes",
			args: &topology.Snapshot{
				Nodes: []topology.NodeView{
					{
						Served: 3,
					},
					{
						Served: 4,
					},
				},
				Edges: []topology.EdgeView{
					{
						Calls:       5,
						FailedCalls: 1,
					},
					{
						Calls: 7,
					},
				},
			},
			want: snapshotTotals{
				Calls:  12,
				Served: 7,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := snapshotTotals{
				Calls:  tt.args.CallsTotal(),
				Served: tt.args.ServedTotal(),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("totals mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func randomlyAged(t *testing.T, seed uint64) *topology.Builder {
	t.Helper()
	const now, nodes, edges = 200_000, 37, 400
	rng := rand.New(rand.NewPCG(seed, seed))
	ago := func(least, most int) clock.Reading {
		return clock.Reading(now - least - rng.IntN(most-least))
	}
	builder := worstGraphTB(t, graphLimits(nodes, edges))
	markEverythingAt(builder.Graph, now)
	builder.Graph.Observed.Pauses = clock.Pauses{}
	for index := range builder.Graph.Evidence {
		builder.Graph.Evidence[index] = graph.Evidence{
			HeardAt:         ago(0, 40),
			FailedAt:        ago(200, 1_000),
			CallUnknownAt:   ago(200, 1_000),
			CallerUnknownAt: ago(200, 1_000),
		}
		if rng.IntN(2) == 0 {
			builder.Graph.Evidence[index].FailedAt = ago(90_000, 100_000)
		}
	}
	for _, edge := range builder.Graph.Edges {
		edge.CalledAt = ago(0, 100_000)
		if rng.IntN(2) == 0 {
			edge.CalledAt = now
		}
	}
	return builder
}

func TestStatusCountsMatchAWalkByIdentifier(t *testing.T) {
	var seen topology.EdgeStatuses
	for seed := range uint64(50) {
		builder := randomlyAged(t, seed)
		snapshot, view, now := builder.Snapshot(), builder.Graph.CurrentView(), builder.Graph.Observed.Moment()
		evidenceOf := map[string]*graph.Evidence{}
		for index := range view.Nodes {
			evidenceOf[view.Nodes[index].ID] = &builder.Graph.Evidence[view.Nodes[index].Handle]
		}
		var want topology.EdgeStatuses
		counters := map[graph.Status]*int{
			graph.Active:      &want.Active,
			graph.Inactive:    &want.Inactive,
			graph.Unconfirmed: &want.Unconfirmed,
			graph.Hidden:      &want.Hidden,
			graph.Unknown:     &want.Unknown,
		}
		for index := range view.Edges {
			edge := &view.Edges[index]
			status := edge.StatusAt(now, evidenceOf[edge.Source], evidenceOf[edge.Target])
			*counters[status]++
			if got := snapshot.Edges[index].Status; got != status {
				t.Fatalf("seed %d, %s → %s: status %d, want %d", seed, edge.Source, edge.Target, got, status)
			}
		}
		got := snapshot.EdgeStatuses()
		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("seed %d: statuses (-want +got):\n%s", seed, diff)
		}
		seen.Active += got.Active
		seen.Inactive += got.Inactive
		seen.Unconfirmed += got.Unconfirmed
		seen.Hidden += got.Hidden
		seen.Unknown += got.Unknown
	}
	if min(seen.Active, seen.Inactive, seen.Unconfirmed, seen.Hidden, seen.Unknown) == 0 {
		t.Errorf("statuses %+v, want every one of them", seen)
	}
}
