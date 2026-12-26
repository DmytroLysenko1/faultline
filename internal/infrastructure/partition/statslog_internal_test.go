package partition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	statsRevision     = 7
	statsMaxPending   = 50
	statsWindow       = 10 * time.Second
	watermarkBehind   = 45 * time.Second
	epochWatermark    = "2023-11-14T22:13:20Z"
	subjectsOffered   = 102
	operationsOffered = 60
	overflowOffered   = 42
	secretOperation   = "GET /secret-op-7f3a"
	secretMarker      = "secret-op"
	balancedPairs     = 40
	latePairs         = 5
	fewOperations     = 2
	flushAhead        = time.Hour
	maxStatsLine      = 4 << 10
	statsEvent        = "pipeline stats"
)

func edgesWith(status graph.Status, calls ...uint64) []topology.EdgeView {
	return lo.Map(calls, func(count uint64, _ int) topology.EdgeView {
		return topology.EdgeView{
			Calls:  count,
			Status: status,
		}
	})
}

func statsSnapshot(watermarkKnown bool) *topology.Snapshot {
	return &topology.Snapshot{
		Revision: statsRevision,
		Nodes: []topology.NodeView{
			{
				Served: 70,
			},
			{
				Served: 71,
			},
		},
		Edges: slices.Concat(
			edgesWith(graph.Active, 80, 81),
			edgesWith(graph.Inactive, 82, 83, 84),
			edgesWith(graph.Unconfirmed, 85, 86, 87, 88),
			edgesWith(graph.Hidden, 89, 90, 91, 92, 93),
			edgesWith(graph.Unknown, 94),
		),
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
			now := telemetrytest.Epoch().Add(watermarkBehind)
			attrs := statsAttrs(statsSnapshot(tt.args.watermarkKnown), statsMaxPending, processing.Timings{}, now)
			if diff := cmp.Diff(tt.want, logtest.AttrValues(attrs)["windows"]); diff != "" {
				t.Errorf("windows (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheSnapshotStatsCountTheGraphAndTotalItsCallsAndServedRequestsInAFixedOrder(t *testing.T) {
	attrs := statsAttrs(statsSnapshot(true), statsMaxPending, processing.Timings{}, telemetrytest.Epoch())
	var keys []string
	for _, attr := range attrs {
		keys = append(keys, attr.Key)
	}
	wantKeys := []string{"revision", "nodes", "edges", "pairing", "graph", "windows", "cardinality", "sketch", "pipeline"}
	if diff := cmp.Diff(wantKeys, keys); diff != "" {
		t.Errorf("keys (-want +got):\n%s", diff)
	}
	got := logtest.AttrValues(attrs)
	want := map[string]any{
		"revision": uint64(statsRevision),
		"nodes":    int64(2),
		"edges":    int64(15),
		"graph": map[string]any{
			"graph_overflow":      uint64(8),
			"unanswered_overflow": uint64(9),
			"node_overflow":       uint64(10),
			"calls_total":         uint64(1305),
			"served_total":        uint64(141),
			"edges_active":        int64(2),
			"edges_inactive":      int64(3),
			"edges_unconfirmed":   int64(4),
			"edges_hidden":        int64(5),
			"edges_unknown":       int64(1),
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

func loggedTraffic() *traffic.Stats {
	return &traffic.Stats{
		Operations: stream.Stats{
			Series: 200,
		},
		Overflow: stream.Stats{
			Series: 300,
		},
		Sketch: sketch.ArenaStats{
			Budget:            8_388_608,
			InUse:             4_096,
			CollapsedAdds:     41,
			CollapsedSketches: 42,
			DroppedSamples:    43,
		},
		Cardinality: cardinality.Stats{
			Operations:      51,
			OwnersOverLimit: 52,
		},
		SeriesLimitReached: true,
	}
}

func TestTheCardinalityGroupNamesTheSeriesOfBothEnginesAndTheOwnersOverTheLimit(t *testing.T) {
	want := map[string]any{
		"operations":           int64(51),
		"operation_series":     int64(200),
		"overflow_series":      int64(300),
		"services_over_limit":  int64(52),
		"series_limit_reached": true,
	}
	if diff := cmp.Diff(want, logtest.AttrValues(cardinalityValue(loggedTraffic()).Group())); diff != "" {
		t.Errorf("cardinality (-want +got):\n%s", diff)
	}
}

func TestTheSketchGroupNamesTheArenaUseAndWhatItCollapsedOrDropped(t *testing.T) {
	want := map[string]any{
		"entries_in_use":     int64(4_096),
		"budget":             int64(8_388_608),
		"collapsed_adds":     uint64(41),
		"collapsed_sketches": uint64(42),
		"dropped_samples":    uint64(43),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(sketchValue(loggedTraffic()).Group())); diff != "" {
		t.Errorf("sketch (-want +got):\n%s", diff)
	}
}

func TestTheStatsLinePrintsThePairingOfItsSnapshotNextToTheLimit(t *testing.T) {
	snapshot := statsSnapshot(true)
	snapshot.PairingStats.Pending = 7

	attrs := statsAttrs(snapshot, statsMaxPending, processing.Timings{}, telemetrytest.Epoch())

	pairing, _ := logtest.AttrValues(attrs)["pairing"].(map[string]any)
	want := map[string]any{
		"pending":     uint64(7),
		"max_pending": int64(50),
	}
	if diff := cmp.Diff(want, logtest.PickedValues(pairing, "pending", "max_pending")); diff != "" {
		t.Errorf("pairing (-want +got):\n%s", diff)
	}
}

func TestThePairingStatsLogEveryCounterUnderItsName(t *testing.T) {
	stats := &matcher.Stats{
		Observed:         21,
		Matched:          5,
		Duplicate:        1,
		Unpairable:       2,
		Evicted:          3,
		Expired:          4,
		Pending:          7,
		ExpiredCaller:    8,
		EvictedCaller:    9,
		TombstoneEvicted: 6,
	}
	want := map[string]any{
		"observed":          uint64(21),
		"matched":           uint64(5),
		"duplicate":         uint64(1),
		"unpairable":        uint64(2),
		"evicted":           uint64(3),
		"expired":           uint64(4),
		"pending":           uint64(7),
		"max_pending":       int64(50),
		"expired_caller":    uint64(8),
		"evicted_caller":    uint64(9),
		"tombstone_evicted": uint64(6),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(pairingValue(stats, statsMaxPending).Group())); diff != "" {
		t.Errorf("pairing (-want +got):\n%s", diff)
	}
}

func TestTheEngineStatsLogEveryCounterUnderItsName(t *testing.T) {
	stats := &stream.Stats{
		Series:       100,
		Capacity:     101,
		Offered:      102,
		OnTime:       103,
		LateAccepted: 104,
		LateDropped:  105,
		NoWatermark:  106,
		Reassigned:   107,
		PanesEarly:   108,
		PanesOnTime:  109,
		PanesLate:    110,
		Retired:      111,
	}
	want := map[string]any{
		"series":                int64(100),
		"capacity":              int64(101),
		"offered":               uint64(102),
		"on_time":               uint64(103),
		"late_accepted":         uint64(104),
		"late_dropped":          uint64(105),
		"no_watermark":          uint64(106),
		"clock_skew_reassigned": uint64(107),
		"panes_early":           uint64(108),
		"panes_on_time":         uint64(109),
		"panes_late":            uint64(110),
		"retired":               uint64(111),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(engineValue(stats).Group())); diff != "" {
		t.Errorf("engine (-want +got):\n%s", diff)
	}
}

func nameOperations(spans []span.Span) {
	for index := range spans {
		spans[index].Operation = operation.Operation{
			Protocol: operation.ProtocolHTTP,
			Name:     fmt.Sprintf("%s-%d", secretOperation, index),
		}
	}
}

func secretTraffic(t *testing.T) *topology.Snapshot {
	t.Helper()
	limits := topologytest.Limits()
	limits.MaxOperationsPerService = fewOperations
	builder, err := topology.NewBuilder(&limits, telemetrytest.Epoch())
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	end := telemetrytest.Epoch().Add(time.Second)
	onTime := processingtest.TimedPairs(t, 1, balancedPairs, end)
	nameOperations(onTime.Spans)
	builder.Apply(&onTime)
	closed := end.Add(flushAhead)
	builder.Apply(new(batch.Heartbeat(batch.AtOnce(closed))))
	late := processingtest.TimedPairs(t, balancedPairs+1, latePairs, end)
	nameOperations(late.Spans)
	arrived, err := batch.New(late.Spans, closed)
	if err != nil {
		t.Fatalf("batch.New: %v", err)
	}
	builder.Apply(&arrived)
	return builder.Snapshot()
}

func statsLine(t *testing.T, snapshot *topology.Snapshot, timings processing.Timings) (map[string]any, string) {
	t.Helper()
	var raw bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&raw, nil))
	groups := statsAttrs(snapshot, statsMaxPending, timings, snapshot.Watermark.Add(watermarkBehind))
	logger.LogAttrs(t.Context(), slog.LevelInfo, statsEvent, groups...)
	line := map[string]any{}
	if err := json.Unmarshal(raw.Bytes(), &line); err != nil {
		t.Fatalf("stats line is not JSON: %v", err)
	}
	return line, raw.String()
}

func counter(group map[string]any, engine, name string) float64 {
	return group[engine].(map[string]any)[name].(float64)
}

func engineBalanced(windows map[string]any, engine string) bool {
	arrived := counter(windows, engine, "on_time") + counter(windows, engine, "late_accepted") +
		counter(windows, engine, "late_dropped") + counter(windows, engine, "no_watermark")
	return counter(windows, engine, "offered") == arrived
}

func TestOneStatsLineBalancesI6I10AndI11(t *testing.T) {
	line, _ := statsLine(t, secretTraffic(t), processing.Timings{})
	windows, graphGroup := line["windows"].(map[string]any), line["graph"].(map[string]any)
	offered := counter(windows, "subjects", "offered")
	got := map[string]bool{
		"I6 subjects":   engineBalanced(windows, "subjects"),
		"I6 operations": engineBalanced(windows, "operations"),
		"I6 overflow":   engineBalanced(windows, "overflow"),
		"I10":           graphGroup["calls_total"].(float64)+graphGroup["served_total"].(float64) == offered,
		"I11 offered":   counter(windows, "operations", "offered")+counter(windows, "overflow", "offered") == offered,
		"I11 late":      counter(windows, "operations", "late_dropped") == counter(windows, "subjects", "late_dropped"),
		"traffic":       offered > 0,
		"late":          counter(windows, "subjects", "late_dropped") > 0,
		"overflow":      counter(windows, "overflow", "offered") > 0,
		"on time":       counter(windows, "operations", "on_time") > 0,
	}
	want := map[string]bool{
		"I6 subjects":   true,
		"I6 operations": true,
		"I6 overflow":   true,
		"I10":           true,
		"I11 offered":   true,
		"I11 late":      true,
		"traffic":       true,
		"late":          true,
		"overflow":      true,
		"on time":       true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("formulas from one line (-want +got):\n%s\nline: %v", diff, line)
	}
}

func TestTheStatsLineNeverNamesAnOperationAndStaysSmall(t *testing.T) {
	_, raw := statsLine(t, secretTraffic(t), processing.Timings{})
	if strings.Contains(raw, secretMarker) {
		t.Errorf("the stats line names an operation:\n%s", raw)
	}
	if len(raw) > maxStatsLine {
		t.Errorf("stats line of %d bytes, want at most %d", len(raw), maxStatsLine)
	}
}

func TestTheStatsGroupsEndWithThePipelineTimingsInMicroseconds(t *testing.T) {
	timings := processing.Timings{
		Iteration:  1500 * time.Microsecond,
		Apply:      2 * time.Millisecond,
		Fire:       7 * time.Microsecond,
		Publish:    time.Second,
		Checkpoint: time.Minute,
	}
	groups := statsAttrs(&topology.Snapshot{}, statsMaxPending, timings, telemetrytest.Epoch())
	last := groups[len(groups)-1]
	got := map[string]any{
		last.Key: logtest.AttrValues(last.Value.Group()),
	}
	want := map[string]any{
		"pipeline": map[string]any{
			"iteration_max_us": int64(1500),
			"apply_max_us":     int64(2000),
			"fire_max_us":      int64(7),
			"publish_max_us":   int64(1_000_000),
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("last group (-want +got):\n%s", diff)
	}
}

func TestTheStatsLineReportsTheWatermarkLagBehindTheClockItIsGiven(t *testing.T) {
	line, _ := statsLine(t, secretTraffic(t), processing.Timings{})
	windows := line["windows"].(map[string]any)
	got := map[string]any{
		"watermark_known":       windows["watermark_known"],
		"watermark_lag_seconds": windows["watermark_lag_seconds"],
	}
	want := map[string]any{
		"watermark_known":       true,
		"watermark_lag_seconds": float64(45),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("watermark (-want +got):\n%s", diff)
	}
}
