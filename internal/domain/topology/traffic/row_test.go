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

func panicOf(read func()) (reason any) {
	defer func() {
		reason = recover()
	}()
	read()
	return nil
}

func TestAKeptRowPanicsInsteadOfNamingAnotherOne(t *testing.T) {
	const readTooLate = "traffic: a row is read after its call"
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
	for i, row := range sink.rows {
		got := [3]any{
			panicOf(func() {
				row.Names()
			}),
			panicOf(func() {
				row.OperationName()
			}),
			panicOf(func() {
				row.AppendLatency(nil)
			}),
		}
		if diff := cmp.Diff([3]any{readTooLate, readTooLate, readTooLate}, got); diff != "" {
			t.Errorf("row %d, read after its call: panics of Names, OperationName and AppendLatency (-want +got):\n%s", i, diff)
		}
	}
}
