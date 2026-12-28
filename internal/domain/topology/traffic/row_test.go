package traffic_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

func TestARowCarriesTheLatencyOfASubjectAndTheNameOfAnOperation(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(5), at(5), func() {
		h.callPaths(perService+1, at(1))
	})
	h.flush()

	named := func(name string) topologytest.LoggedRow {
		subject := edgeSeries(traffic.SeriesSubject)
		return topologytest.LoggedRow{
			From:   base,
			Series: operationSeries(&subject, httpOperation(name)),
			Counts: red.Counts{
				Requests: 1,
			},
		}
	}
	want := []topologytest.LoggedRow{{
		From:   base,
		Series: edgeSeries(traffic.SeriesSubject),
		Counts: red.Counts{
			Requests: perService + 1,
		},
		Latency: topologytest.LatencyBins(t, callLatency, callLatency, callLatency, callLatency),
	}}
	for path := range perService {
		want = append(want, named(fmt.Sprintf("GET /item-%d", path)))
	}
	want = append(want, topologytest.LoggedRow{
		From:   base,
		Series: edgeSeries(traffic.SeriesOverflow),
		Counts: red.Counts{
			Requests: 1,
		},
	})
	if diff := cmp.Diff(want, h.log.Rows()); diff != "" {
		t.Errorf("rows of four operations, three of them admitted (-want +got):\n%s", diff)
	}
}

type keepingSink struct {
	rows []traffic.Row
}

func (*keepingSink) Open(time.Time, time.Time, bool, traffic.Pause) {}

func (s *keepingSink) Row(row traffic.Row) {
	s.rows = append(s.rows, row)
}

func (*keepingSink) Close() {}

type prefixingSink struct {
	alone    [][]byte
	prefixed [][]byte
}

func (*prefixingSink) Open(time.Time, time.Time, bool, traffic.Pause) {}

func (s *prefixingSink) Row(row traffic.Row) {
	s.alone = append(s.alone, row.AppendLatency(nil))
	s.prefixed = append(s.prefixed, row.AppendLatency([]byte("kept")))
}

func (*prefixingSink) Close() {}

func TestTheLatencyOfARowGoesBehindWhatTheSinkHolds(t *testing.T) {
	sink := &prefixingSink{}
	built, err := traffic.New(testLimits(), sink, nil)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	h := &harness{
		t:       t,
		traffic: built,
	}
	built.Continuity = topologytest.KnownSince(base.Add(-longKnown))
	h.batch(at(5), at(5), func() {
		h.call(at(1), operation.Operation{}, true)
	})
	h.flush()

	if len(sink.alone) != 2 || len(sink.alone[0]) == 0 || len(sink.alone[1]) != 0 {
		t.Fatalf("latency of the rows = %x, want bins for the edge and none for its operation", sink.alone)
	}
	want := lo.Map(sink.alone, func(bins []byte, _ int) []byte {
		return append([]byte("kept"), bins...)
	})
	if diff := cmp.Diff(want, sink.prefixed); diff != "" {
		t.Errorf("latency behind a prefix (-want +got):\n%s", diff)
	}
}

func refusesALateRead(t *testing.T, read func()) {
	t.Helper()
	const want = "traffic: a row is read after its call"
	defer func() {
		if got := recover(); got != any(want) {
			t.Errorf("reading a kept row: panic %v, want %q", got, want)
		}
	}()
	read()
}

func TestAKeptRowPanicsInsteadOfNamingAnotherOne(t *testing.T) {
	sink := &keepingSink{}
	built, err := traffic.New(testLimits(), sink, nil)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	h := &harness{
		t:       t,
		traffic: built,
	}
	built.Continuity = topologytest.KnownSince(base.Add(-longKnown))
	h.batch(at(5), at(5), func() {
		h.call(at(1), operation.Operation{}, true)
		h.traffic.RecordServed(cartNode, servedBy(t, "cart", at(1), operation.Operation{}))
	})
	h.flush()

	counted := lo.Map(sink.rows, func(row traffic.Row, _ int) red.Counts {
		return row.Counts
	})
	served := red.Counts{
		Requests: 1,
	}
	failed := red.Counts{
		Requests: 1,
		Failed:   1,
	}
	if diff := cmp.Diff([]red.Counts{failed, served, failed, served}, counted); diff != "" {
		t.Fatalf("counts of the kept rows (-want +got):\n%s", diff)
	}
	for _, row := range sink.rows {
		refusesALateRead(t, func() {
			row.Names()
		})
		refusesALateRead(t, func() {
			row.OperationName()
		})
		refusesALateRead(t, func() {
			row.AppendLatency(nil)
		})
	}
}
