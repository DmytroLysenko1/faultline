package replay_test

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	windowsGoldenPath   = "test/demo/otel-demo/replay-windows.golden.json"
	flushAhead          = time.Hour
	maxEntriesPerSeries = 16
	fireEveryFew        = 7
	oneOperationEach    = 1
)

var (
	seriesKindNames = map[traffic.SeriesKind]string{
		traffic.SeriesSubject:   "subject",
		traffic.SeriesOperation: "operation",
		traffic.SeriesOverflow:  "overflow",
	}
	subjectKindNames = map[traffic.SubjectKind]string{
		traffic.SubjectNode: "node",
		traffic.SubjectEdge: "edge",
	}
	protocolNames = map[operation.Protocol]string{
		operation.ProtocolUnspecified: "",
		operation.ProtocolHTTP:        "http",
		operation.ProtocolGRPC:        "grpc",
		operation.ProtocolRPC:         "rpc",
	}
	paneKindNames = map[red.PaneKind]string{
		red.PaneOnTime: "on_time",
		red.PaneLate:   "late",
	}
)

type goldenRow struct {
	Series      string    `json:"series"`
	WindowStart time.Time `json:"window_start"`
	Requests    uint64    `json:"requests"`
	Failed      uint64    `json:"failed"`
	LatencyBins string    `json:"latency_bins,omitempty"`
}

type goldenFinal struct {
	Subject        string    `json:"subject"`
	WindowStart    time.Time `json:"window_start"`
	Pane           string    `json:"pane"`
	Revision       uint32    `json:"revision"`
	Requests       uint64    `json:"requests"`
	Failed         uint64    `json:"failed"`
	LatencySamples uint64    `json:"latency_samples"`
	P50            string    `json:"p50"`
	P95            string    `json:"p95"`
	P99            string    `json:"p99"`
	Observed       string    `json:"observed"`
}

type goldenWindows struct {
	Rows   []goldenRow   `json:"rows"`
	Finals []goldenFinal `json:"finals"`
}

func nameOf[K comparable](t *testing.T, names map[K]string, key K) string {
	t.Helper()
	name, known := names[key]
	if !known {
		t.Fatalf("no golden name for %T %v", key, key)
	}
	return name
}

func goldenRows(t *testing.T, rows []topologytest.LoggedRow) []goldenRow {
	t.Helper()
	return lo.Map(rows, func(row topologytest.LoggedRow, _ int) goldenRow {
		series := &row.Series
		return goldenRow{
			Series: fmt.Sprintf("%s %s %s/%s → %s/%s %s %q", nameOf(t, seriesKindNames, series.Kind),
				nameOf(t, subjectKindNames, series.Subject), series.Caller.Namespace, series.Caller.Name,
				series.Callee.Namespace, series.Callee.Name, nameOf(t, protocolNames, series.Operation.Protocol),
				series.Operation.Name),
			WindowStart: row.From.UTC(),
			Requests:    row.Counts.Requests,
			Failed:      row.Counts.Failed,
			LatencyBins: hex.EncodeToString(row.Latency),
		}
	})
}

func finalsOf(snapshot *topology.Snapshot) map[string]red.WindowStats {
	finals := make(map[string]red.WindowStats)
	for i := range snapshot.Nodes {
		finals["node "+snapshot.Nodes[i].ID] = snapshot.Nodes[i].Final
	}
	for i := range snapshot.Edges {
		edge := &snapshot.Edges[i]
		finals[fmt.Sprintf("edge %s → %s", edge.Source, edge.Target)] = edge.Final
	}
	maps.DeleteFunc(finals, func(_ string, final red.WindowStats) bool {
		return final.IsZero()
	})
	return finals
}

func goldenFinals(t *testing.T, snapshot *topology.Snapshot) []goldenFinal {
	t.Helper()
	finals := finalsOf(snapshot)
	return lo.Map(slices.Sorted(maps.Keys(finals)), func(subject string, _ int) goldenFinal {
		stats := finals[subject]
		return goldenFinal{
			Subject:        subject,
			WindowStart:    time.Unix(0, stats.StartUnixNano).UTC(),
			Pane:           nameOf(t, paneKindNames, stats.Kind),
			Revision:       stats.Revision,
			Requests:       stats.Requests,
			Failed:         stats.Failed,
			LatencySamples: stats.LatencySamples,
			P50:            stats.P50.String(),
			P95:            stats.P95.String(),
			P99:            stats.P99.String(),
			Observed:       stats.Observed.String(),
		}
	})
}

func replayWindows(t *testing.T, limits *topology.Limits, afterApply func(*topology.Builder)) (*topologytest.WindowLog,
	*topology.Snapshot,
) {
	t.Helper()
	log := &topologytest.WindowLog{}
	builder, last := replayInto(t, limits, otlptest.DemoLines(t), afterApply, topology.WithWindowSink(log))
	builder.Apply(new(batch.Heartbeat(batch.AtOnce(last.Add(flushAhead)))))
	return log, builder.Snapshot()
}

func readWindowsGolden(t *testing.T, got *goldenWindows) goldenWindows {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), windowsGoldenPath)
	if os.Getenv(updateGoldenEnv) != "" {
		t.Logf("regenerating %s", path)
		encoded, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatalf("encode windows: %v", err)
		}
		if err := os.WriteFile(path, append(encoded, '\n'), goldenFileMode); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (regenerate with %s=1): %v", path, updateGoldenEnv, err)
	}
	var decoded goldenWindows
	if err := json.Unmarshal(stored, &decoded); err != nil {
		t.Fatalf("decode golden: %v", err)
	}
	return decoded
}

func noFire(*topology.Builder) {}

func fireEvery(records int) func(*topology.Builder) {
	applied := 0
	return func(builder *topology.Builder) {
		applied++
		if applied%records == 0 {
			builder.Fire()
		}
	}
}

func TestReplayWindowsMatchTheGolden(t *testing.T) {
	replayed := func(afterApply func(*topology.Builder)) (goldenWindows, *topology.Snapshot) {
		log, snapshot := replayWindows(t, defaultLimits(), afterApply)
		return goldenWindows{
			Rows:   goldenRows(t, log.Rows()),
			Finals: goldenFinals(t, snapshot),
		}, snapshot
	}
	quiet, _ := replayed(noFire)
	want := readWindowsGolden(t, &quiet)
	if len(want.Rows) == 0 || len(want.Finals) == 0 {
		t.Fatal("the demo dump closed no window")
	}
	tests := []struct {
		Name      string
		Args      func(*topology.Builder)
		WantEarly bool
	}{
		{
			Name: "without Fire",
			Args: noFire,
		},
		{
			Name:      "with Fire after every record",
			Args:      fireEvery(1),
			WantEarly: true,
		},
		{
			Name:      "with Fire after every few records",
			Args:      fireEvery(fireEveryFew),
			WantEarly: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			got, snapshot := replayed(tt.Args)
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("windows (-golden +got); regenerate with %s=1 only after reviewing the diff:\n%s",
					updateGoldenEnv, diff)
			}
			if early := snapshot.TrafficStats.Subjects.PanesEarly > 0; early != tt.WantEarly {
				t.Errorf("early panes shown = %v, want %v: Fire must have run for the case to prove I8", early, tt.WantEarly)
			}
		})
	}
}

func TestReplayFinalsHoldTheSummaryInvariants(t *testing.T) {
	_, snapshot := replayWindows(t, defaultLimits(), noFire)
	finals := finalsOf(snapshot)
	if len(finals) == 0 {
		t.Fatal("the demo dump left no final")
	}
	for subject, stats := range finals {
		ordered := stats.P50 <= stats.P95 && stats.P95 <= stats.P99
		if !ordered || stats.Failed > stats.Requests || stats.LatencySamples > stats.Requests {
			t.Errorf("the final of %s breaks the summary rules: %+v", subject, stats)
		}
	}
}

func countedInRows(rows []topologytest.LoggedRow) (subjects, operations uint64) {
	for i := range rows {
		row := &rows[i]
		if row.Series.Kind == traffic.SeriesSubject {
			subjects += row.Counts.Requests
			continue
		}
		operations += row.Counts.Requests
	}
	return subjects, operations
}

type accounting struct {
	SubjectsOffered, OperationsOffered, Accepted   uint64
	SubjectRows, OperationRows                     uint64
	SubjectSeries, OperationSeries, OverflowSeries int
	SketchInUse, Operations                        int
}

func TestReplayWindowsAccountForEveryEvent(t *testing.T) {
	tight := defaultLimits()
	tight.MaxOperationsPerService = oneOperationEach
	tests := []struct {
		Name         string
		Args         *topology.Limits
		WantOverflow bool
	}{
		{
			Name: "default limits",
			Args: defaultLimits(),
		},
		{
			Name:         "one operation per service",
			Args:         tight,
			WantOverflow: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			log, snapshot := replayWindows(t, tt.Args, noFire)
			graphEvents := servedAndCalled(snapshot)
			if graphEvents == 0 {
				t.Fatal("the demo dump produced no calls or served requests")
			}
			stats := &snapshot.TrafficStats
			subjects, operations := countedInRows(log.Rows())
			want := accounting{
				SubjectsOffered:   graphEvents,
				OperationsOffered: graphEvents,
				Accepted:          graphEvents,
				SubjectRows:       graphEvents,
				OperationRows:     graphEvents,
			}
			got := accounting{
				SubjectsOffered:   stats.Subjects.Offered,
				OperationsOffered: stats.Operations.Offered + stats.Overflow.Offered,
				Accepted:          stats.Subjects.OnTime + stats.Subjects.LateAccepted,
				SubjectRows:       subjects,
				OperationRows:     operations,
				SubjectSeries:     stats.Subjects.Series,
				OperationSeries:   stats.Operations.Series,
				OverflowSeries:    stats.Overflow.Series,
				SketchInUse:       stats.Sketch.InUse,
				Operations:        stats.Cardinality.Operations,
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("accounting after the flush (-want +got):\n%s", diff)
			}
			if overflow := stats.Overflow.Offered > 0; overflow != tt.WantOverflow {
				t.Errorf("overflow offered %d, want overflow %v", stats.Overflow.Offered, tt.WantOverflow)
			}
		})
	}
}

func servedAndCalled(snapshot *topology.Snapshot) uint64 {
	var events uint64
	for i := range snapshot.Edges {
		events += snapshot.Edges[i].Calls
	}
	for i := range snapshot.Nodes {
		events += snapshot.Nodes[i].Served
	}
	return events
}

func TestReplaySketchEntriesPerSeriesStaySmall(t *testing.T) {
	var peak float64
	replayWindows(t, defaultLimits(), func(builder *topology.Builder) {
		stats := builder.Snapshot().TrafficStats
		if stats.Subjects.Series > 0 {
			peak = max(peak, float64(stats.Sketch.InUse)/float64(stats.Subjects.Series))
		}
	})
	t.Logf("B4: at most %.1f sketch entries per subject series", peak)
	if peak == 0 || peak > maxEntriesPerSeries {
		t.Errorf("B4: peak %.1f sketch entries per subject series, want (0, %d]", peak, maxEntriesPerSeries)
	}
}
