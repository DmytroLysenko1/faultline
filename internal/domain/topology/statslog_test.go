package topology_test

import (
	"maps"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	statsRevision     = 7
	statsWindow       = 10 * time.Second
	watermarkBehind   = 45 * time.Second
	epochWatermark    = "2023-11-14T22:13:20Z"
	subjectsOffered   = 102
	operationsOffered = 60
	overflowOffered   = 42
)

func statsSnapshot(watermarkKnown bool) *topology.Snapshot {
	return &topology.Snapshot{
		Revision: statsRevision,
		Nodes: []topology.NodeView{
			{
				Node: graph.Node{
					Served: 70,
				},
			},
			{
				Node: graph.Node{
					Served: 71,
				},
			},
		},
		Edges: []topology.EdgeView{
			{
				Edge: graph.Edge{
					Calls: 80,
				},
			},
			{
				Edge: graph.Edge{
					Calls: 81,
				},
			},
			{
				Edge: graph.Edge{
					Calls: 82,
				},
			},
		},
		WindowSize:     statsWindow,
		Watermark:      telemetrytest.Epoch(),
		WatermarkKnown: watermarkKnown,
		TrafficStats: traffic.Stats{
			Subjects: stream.Stats{
				Offered: subjectsOffered,
			},
			Operations: stream.Stats{
				Offered: operationsOffered,
			},
			Overflow: stream.Stats{
				Offered: overflowOffered,
			},
			Untimed:        61,
			LatencyUnknown: 62,
			Heartbeats:     63,
			Finals:         64,
		},
		GraphStats: graph.Stats{
			GraphOverflow:      8,
			UnansweredOverflow: 9,
			NodeOverflow:       10,
		},
	}
}

func offeredEngine(offered uint64) map[string]any {
	return map[string]any{
		"series":                int64(0),
		"capacity":              int64(0),
		"offered":               offered,
		"on_time":               uint64(0),
		"late_accepted":         uint64(0),
		"late_dropped":          uint64(0),
		"no_watermark":          uint64(0),
		"clock_skew_reassigned": uint64(0),
		"panes_early":           uint64(0),
		"panes_on_time":         uint64(0),
		"panes_late":            uint64(0),
		"retired":               uint64(0),
	}
}

func statsWindows(watermark map[string]any) map[string]any {
	windows := map[string]any{
		"window_size_seconds": float64(10),
		"heartbeats":          uint64(63),
		"finals":              uint64(64),
		"untimed":             uint64(61),
		"latency_unknown":     uint64(62),
		"subjects":            offeredEngine(subjectsOffered),
		"operations":          offeredEngine(operationsOffered),
		"overflow":            offeredEngine(overflowOffered),
	}
	maps.Copy(windows, watermark)
	return windows
}

func TestTheSnapshotStatsLogTheWatermarkLagBehindTheStatsClockOnlyWhenTheWatermarkIsKnown(t *testing.T) {
	type args struct {
		watermarkKnown bool
	}
	tests := []struct {
		name string
		args args
		want map[string]any
	}{
		{
			name: "a known watermark is logged with its lag behind the stats clock",
			args: args{
				watermarkKnown: true,
			},
			want: statsWindows(map[string]any{
				"watermark_known":       true,
				"watermark":             epochWatermark,
				"watermark_lag_seconds": float64(45),
			}),
		},
		{
			name: "an unknown watermark leaves the watermark and its lag out",
			args: args{},
			want: statsWindows(map[string]any{
				"watermark_known": false,
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			attrs := statsSnapshot(tt.args.watermarkKnown).StatsAttrs(telemetrytest.Epoch().Add(watermarkBehind))
			if diff := cmp.Diff(tt.want, logtest.AttrValues(attrs)["windows"]); diff != "" {
				t.Errorf("windows (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheSnapshotStatsCountTheGraphAndTotalItsCallsAndServedRequestsInAFixedOrder(t *testing.T) {
	attrs := statsSnapshot(true).StatsAttrs(telemetrytest.Epoch())
	var keys []string
	for _, attr := range attrs {
		keys = append(keys, attr.Key)
	}
	wantKeys := []string{"revision", "nodes", "edges", "pairing", "graph", "windows", "cardinality", "sketch"}
	if diff := cmp.Diff(wantKeys, keys); diff != "" {
		t.Errorf("keys (-want +got):\n%s", diff)
	}
	got := logtest.AttrValues(attrs)
	want := map[string]any{
		"revision": uint64(statsRevision),
		"nodes":    int64(2),
		"edges":    int64(3),
		"graph": map[string]any{
			"graph_overflow":      uint64(8),
			"unanswered_overflow": uint64(9),
			"node_overflow":       uint64(10),
			"calls_total":         uint64(243),
			"served_total":        uint64(141),
		},
	}
	picked := map[string]any{}
	for key := range want {
		picked[key] = got[key]
	}
	if diff := cmp.Diff(want, picked); diff != "" {
		t.Errorf("stats (-want +got):\n%s", diff)
	}
}
