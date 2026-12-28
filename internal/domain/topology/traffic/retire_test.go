package traffic_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

type block struct {
	From, To  int
	NodesFull bool
	Kinds     []traffic.SeriesKind
}

func (h *harness) blocks() []block {
	return lo.Map(h.log.Windows, func(window topologytest.LoggedWindow, _ int) block {
		seen := block{
			From:      second(window.From),
			To:        second(window.To),
			NodesFull: window.NodesFull,
		}
		for i := range window.Rows {
			seen.Kinds = append(seen.Kinds, window.Rows[i].Series.Kind)
		}
		return seen
	})
}

func (h *harness) callPaths(paths int, end time.Time) {
	for path := range paths {
		h.call(end, httpOperation(fmt.Sprintf("GET /item-%d", path)), false)
	}
}

func TestAWindowClosesOnceAcrossTheThreeEngines(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(15), at(15), func() {
		h.callPaths(1, at(12))
		h.callPaths(perService+1, at(2))
	})
	h.heartbeat(at(80))
	const subject, op, overflow = traffic.SeriesSubject, traffic.SeriesOperation, traffic.SeriesOverflow
	want := []block{
		{
			From: -50,
			To:   0,
		},
		{
			From:  0,
			To:    10,
			Kinds: []traffic.SeriesKind{subject, op, op, op, overflow},
		},
		{
			From:  10,
			To:    20,
			Kinds: []traffic.SeriesKind{subject, op},
		},
	}
	if diff := cmp.Diff(want, h.blocks()); diff != "" {
		t.Errorf("blocks of two windows held by three engines (-want +got):\n%s", diff)
	}
}

func TestWindowsCloseInOrderWhenOnlyTheLaterOneOverflows(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(15), at(15), func() {
		h.callPaths(perService, at(2))
		h.call(at(12), httpOperation("GET /one-too-many"), false)
	})
	h.heartbeat(at(80))
	const subject, op, overflow = traffic.SeriesSubject, traffic.SeriesOperation, traffic.SeriesOverflow
	want := []block{
		{
			From: -50,
			To:   0,
		},
		{
			From:  0,
			To:    10,
			Kinds: []traffic.SeriesKind{subject, op, op, op},
		},
		{
			From:  10,
			To:    20,
			Kinds: []traffic.SeriesKind{subject, overflow},
		},
	}
	if diff := cmp.Diff(want, h.blocks()); diff != "" {
		t.Errorf("blocks of two windows, the later one with an overflow (-want +got):\n%s", diff)
	}
}

func TestIdleWindowsBecomeOneEmptyBlock(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(5), at(5), func() {
		h.callPaths(1, at(1))
	})
	h.traffic.Begin(new(batch.Heartbeat(batch.AtOnce(at(3600)))), true)
	h.traffic.End()
	want := []block{
		{
			From:      -60,
			To:        0,
			NodesFull: true,
		},
		{
			From:      0,
			To:        10,
			NodesFull: true,
			Kinds:     []traffic.SeriesKind{traffic.SeriesSubject, traffic.SeriesOperation},
		},
		{
			From:      10,
			To:        3540,
			NodesFull: true,
		},
	}
	if diff := cmp.Diff(want, h.blocks()); diff != "" {
		t.Errorf("blocks of an hour with one call (-want +got):\n%s", diff)
	}
}

func TestWindowsBeforeTheBoundAreCountedNotOpened(t *testing.T) {
	type outcome struct {
		Blocks    []block
		Uncovered uint64
	}
	tests := []struct {
		Name string
		Args func(built *traffic.Traffic)
		Want outcome
	}{
		{Name: "the bound is unknown", Args: func(built *traffic.Traffic) {
			built.Continue(traffic.Continuity{})
		}, Want: outcome{
			Uncovered: 360,
		}},
		{Name: "the bound falls into idle windows", Args: func(built *traffic.Traffic) {
			built.RestartAt(at(5))
		}, Want: outcome{
			Blocks: []block{{
				From: 40,
				To:   3540,
			}},
			Uncovered: 10,
		}},
		{Name: "the bound is the window with traffic", Args: func(built *traffic.Traffic) {
			built.RestartAt(at(-40))
		}, Want: outcome{Blocks: []block{
			{
				From:  0,
				To:    10,
				Kinds: []traffic.SeriesKind{traffic.SeriesSubject, traffic.SeriesOperation},
			},
			{
				From: 10,
				To:   3540,
			},
		}, Uncovered: 6}},
		{Name: "the bound is ahead of every window", Args: func(built *traffic.Traffic) {
			built.RestartAt(at(3600))
		}, Want: outcome{
			Uncovered: 360,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			h := newHarness(t, testLimits())
			h.batch(at(5), at(5), func() {
				h.callPaths(1, at(1))
			})
			tt.Args(h.traffic)
			h.heartbeat(at(3600))
			got := outcome{
				Blocks:    h.blocks(),
				Uncovered: h.traffic.Uncovered,
			}
			if len(got.Blocks) == 0 {
				got.Blocks = nil
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("-60 s to 3540 s, 360 windows (-want +got):\n%s", diff)
			}
		})
	}
}

func TestALateSpanNeverChangesAStoredWindow(t *testing.T) {
	h := newHarness(t, testLimits())
	serve := func(end int) func() {
		return func() {
			h.traffic.RecordServed(cartNode, servedBy(t, "cart", at(end), operation.Operation{}))
		}
	}
	h.batch(at(5), at(5), serve(1))
	h.batch(at(75), at(75), serve(2))
	h.flush()
	opened := lo.Filter(h.blocks(), func(each block, _ int) bool {
		return each.From <= 0 && each.To > 0
	})
	stored := h.rowsOf(traffic.SeriesSubject)
	if len(opened) != 1 || len(stored) != 1 || stored[0].Counts.Requests != 1 || len(h.log.Late) != 1 {
		t.Errorf("window 0–10 s opened %d times with %+v, %d late reports; want one block, one request, one report",
			len(opened), stored, len(h.log.Late))
	}
}

type latencySink struct {
	bins map[traffic.SeriesKind][]byte
	name map[traffic.SeriesKind]operation.Operation
}

func (*latencySink) Open(time.Time, time.Time, bool, traffic.Pause) {}

func (s *latencySink) Row(row *traffic.Row) {
	s.bins[row.Kind] = row.AppendLatency([]byte{0xff})
	s.name[row.Kind] = row.OperationName()
}

func (*latencySink) Close() {}

func TestARowCarriesTheLatencyOfASubjectAndTheNameOfAnOperation(t *testing.T) {
	sink := &latencySink{
		bins: make(map[traffic.SeriesKind][]byte),
		name: make(map[traffic.SeriesKind]operation.Operation),
	}
	built, err := traffic.New(testLimits(), sink, nil)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	h := &harness{
		t:       t,
		traffic: built,
		log:     &topologytest.WindowLog{},
	}
	built.RestartAt(base.Add(-longKnown))
	h.batch(at(5), at(5), func() {
		h.callPaths(perService+1, at(1))
	})
	h.flush()

	arena, err := sketch.NewArena(sketchEntries)
	if err != nil {
		t.Fatalf("sketch.NewArena: %v", err)
	}
	var latencies sketch.Sketch
	for range perService + 1 {
		arena.Add(&latencies, int64(callLatency))
	}
	wantBins := map[traffic.SeriesKind][]byte{
		traffic.SeriesSubject:   arena.AppendBins([]byte{0xff}, &latencies),
		traffic.SeriesOperation: {0xff},
		traffic.SeriesOverflow:  {0xff},
	}
	if diff := cmp.Diff(wantBins, sink.bins); diff != "" {
		t.Errorf("latency by kind of row (-want +got):\n%s", diff)
	}
	wantNames := map[traffic.SeriesKind]operation.Operation{
		traffic.SeriesSubject:   {},
		traffic.SeriesOperation: httpOperation(fmt.Sprintf("GET /item-%d", perService-1)),
		traffic.SeriesOverflow:  {},
	}
	if diff := cmp.Diff(wantNames, sink.name); diff != "" {
		t.Errorf("operation by kind of row (-want +got):\n%s", diff)
	}
}
