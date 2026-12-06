package topology_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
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
						Node: graph.Node{
							Served: 3,
						},
					},
					{
						Node: graph.Node{
							Served: 4,
						},
					},
				},
				Edges: []topology.EdgeView{
					{
						Edge: graph.Edge{
							Calls:       5,
							FailedCalls: 1,
						},
					},
					{
						Edge: graph.Edge{
							Calls: 7,
						},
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
