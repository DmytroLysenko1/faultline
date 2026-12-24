package main

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

const (
	ageingBatches      = 13
	ageingCalledUpTo   = 2
	ageingTracesPerRun = 10
)

func oneEdgeStopsBeingCalled(t *testing.T) [][]span.Span {
	t.Helper()
	batches := make([][]span.Span, ageingBatches)
	for index := range batches {
		at := telemetrytest.Epoch().Add(time.Duration(index) * topologytest.BatchEvery)
		trace := uint64(index * ageingTracesPerRun)
		batches[index] = slices.Concat(
			topologytest.TimedPair(t, trace, "api", "db", at, false),
			[]span.Span{
				topologytest.TimedHalf(t, kind.Internal, trace+1, "shop", at, false),
				topologytest.TimedHalf(t, kind.Internal, trace+2, "pay", at, false),
			},
		)
		if index < ageingCalledUpTo {
			batches[index] = append(batches[index], topologytest.TimedPair(t, trace+3, "shop", "pay", at, false)...)
		}
	}
	return batches
}

func (w *killWorld) stampByWriter(t *testing.T) {
	t.Helper()
	w.proxy.Restamp(func(data []byte) time.Time {
		header, err := record.ReadHeader(data, 0, otlp.MaxBatchFootprint())
		if err != nil {
			t.Errorf("read the header of a delivered record: %v", err)
		}
		return header.WrittenAt
	})
}

func (w *killWorld) checkpointedToTheEnd(t *testing.T) func() bool {
	t.Helper()
	info, found := natsjstest.StreamInfo(t, w.cluster.URLs()[0], w.stream)
	if !found {
		t.Fatalf("no stream %s", w.stream)
	}
	return func() bool {
		state, found := w.pointer(t)
		return found && state.Current != nil && state.Current.Position >= info.State.LastSeq
	}
}

func (l *processorLife) lastGraphStats(t *testing.T) map[string]any {
	t.Helper()
	reports := l.logs.All(t, rolestack.EventPipelineStats)
	if len(reports) == 0 {
		t.Fatalf("no %s:\n%s", rolestack.EventPipelineStats, l.tail())
	}
	graph, _ := reports[len(reports)-1]["graph"].(map[string]any)
	return graph
}

func TestAgeingSurvivesAKill(t *testing.T) {
	world := newKillWorld(t, true)
	world.stampByWriter(t)
	world.writeEvery(t, topologytest.BatchEvery, oneEdgeStopsBeingCalled(t))
	killed := world.start(t)
	killed.reach(t, "checkpoint of the whole journal", world.checkpointedToTheEnd(t))
	killed.kill(t)
	world.expireLease(t)

	restarted := world.start(t)
	restarted.serving(t)
	restarted.stop(t)

	want := map[string]any{
		"calls_total":         15.0,
		"served_total":        15.0,
		"graph_overflow":      0.0,
		"node_overflow":       0.0,
		"unanswered_overflow": 0.0,
		"edges_active":        1.0,
		"edges_inactive":      1.0,
		"edges_unconfirmed":   0.0,
		"edges_hidden":        0.0,
		"edges_unknown":       0.0,
	}
	if diff := cmp.Diff(want, restarted.lastGraphStats(t)); diff != "" {
		t.Errorf("graph in the stats after a restart (-want +got):\n%s\n%s", diff, restarted.tail())
	}
}
