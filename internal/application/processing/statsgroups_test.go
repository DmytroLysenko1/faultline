package processing_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const (
	secretOperation = "GET /secret-op-7f3a"
	secretMarker    = "secret-op"
	balancedPairs   = 40
	latePairs       = 5
	fewOperations   = 2
	flushAhead      = time.Hour
	maxStatsLine    = 4 << 10
	statsEvent      = "pipeline stats"
	statsBehind     = 45 * time.Second
)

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
	builder.Apply(onTime)
	closed := end.Add(flushAhead)
	builder.Apply(batch.Heartbeat(closed))
	late := processingtest.TimedPairs(t, balancedPairs+1, latePairs, end)
	nameOperations(late.Spans)
	arrived, err := batch.New(late.Spans, closed)
	if err != nil {
		t.Fatalf("batch.New: %v", err)
	}
	builder.Apply(arrived)
	return builder.Snapshot()
}

func statsLine(t *testing.T, snapshot *topology.Snapshot, timings processing.Timings) (map[string]any, string) {
	t.Helper()
	var raw bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&raw, nil))
	groups := processing.StatsGroups(snapshot, timings, snapshot.Watermark.Add(statsBehind))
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
	windows, graph := line["windows"].(map[string]any), line["graph"].(map[string]any)
	subjectsOffered := counter(windows, "subjects", "offered")
	got := map[string]bool{
		"I6 subjects":   engineBalanced(windows, "subjects"),
		"I6 operations": engineBalanced(windows, "operations"),
		"I6 overflow":   engineBalanced(windows, "overflow"),
		"I10":           graph["calls_total"].(float64)+graph["served_total"].(float64) == subjectsOffered,
		"I11 offered": counter(windows, "operations", "offered")+counter(windows, "overflow", "offered") ==
			subjectsOffered,
		"I11 late": counter(windows, "operations", "late_dropped") == counter(windows, "subjects", "late_dropped"),
		"traffic":  subjectsOffered > 0,
		"late":     counter(windows, "subjects", "late_dropped") > 0,
		"overflow": counter(windows, "overflow", "offered") > 0,
		"on time":  counter(windows, "operations", "on_time") > 0,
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
	if diff := gocmp.Diff(want, got); diff != "" {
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
	groups := processing.StatsGroups(&topology.Snapshot{}, timings, telemetrytest.Epoch())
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
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("last group (-want +got):\n%s", diff)
	}
	wantLength := 9
	if diff := gocmp.Diff(wantLength, len(groups)); diff != "" {
		t.Errorf("groups (-want +got):\n%s", diff)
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
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("watermark (-want +got):\n%s", diff)
	}
}
