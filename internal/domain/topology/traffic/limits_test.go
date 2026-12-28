package traffic_test

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

const (
	paymentNode  = handle.Node(2)
	frontendPays = handle.Edge(1)
	wiringPrefix = "traffic: "
)

func TestAnOwnerAdmitsNewOperationsAgainOnceItsOldOnesAreForgotten(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(base.Add(5*time.Second), base.Add(5*time.Second), func() {
		for n := range uniquePaths {
			h.call(base.Add(time.Second), httpOperation(fmt.Sprintf("GET /old-%d", n)), false)
		}
	})
	h.flush()
	afterFlush := h.traffic.Stats().OwnersOverLimit
	later := base.Add(flushAhead + time.Minute)
	h.batch(later, later, func() {
		h.call(later.Add(-time.Second), httpOperation("GET /new"), false)
	})

	stats := h.traffic.Stats()
	got := [3]int{len(afterFlush), stats.Operations.Series, stats.Overflow.Series}
	if diff := cmp.Diff([3]int{0, 1, 0}, got); diff != "" {
		t.Errorf("[owners over limit after flush, operation series, overflow series] (-want +got):\n%s", diff)
	}
}

func TestAQuietServiceNextToANoisyOneKeepsItsOperations(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(base.Add(5*time.Second), base.Add(5*time.Second), func() {
		for n := range uniquePaths {
			h.call(base.Add(time.Second), httpOperation(fmt.Sprintf("GET /noise-%d", n)), false)
		}
		quiet := frontendToCart(base.Add(time.Second), httpOperation("POST /pay"), false)
		quiet.Callee = telemetrytest.Service("payment")
		h.traffic.RecordCall(frontendPays, paymentNode, quiet)
	})
	h.flush()

	overflowCallees := lo.Map(h.rowsOf(traffic.SeriesOverflow), func(row topologytest.LoggedRow, _ int) resource.ServiceRef {
		return row.Series.Callee
	})
	if diff := cmp.Diff([]resource.ServiceRef{telemetrytest.Service("cart")}, overflowCallees); diff != "" {
		t.Errorf("callees with an overflow series (-want +got):\n%s", diff)
	}
}

func TestAnOverflowRowNamesTheEdgeItWasCountedFor(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(5), at(5), func() {
		h.callPaths(1, at(1))
		for path := range perService + 1 {
			paid := frontendToCart(at(1), httpOperation(fmt.Sprintf("POST /pay-%d", path)), false)
			paid.Callee = telemetrytest.Service("payment")
			h.traffic.RecordCall(frontendPays, paymentNode, paid)
		}
	})
	h.flush()

	want := edgeSeries(traffic.SeriesOverflow)
	want.Callee = telemetrytest.Service("payment")
	named := lo.Map(h.rowsOf(traffic.SeriesOverflow), func(row topologytest.LoggedRow, _ int) topologytest.Series {
		return row.Series
	})
	if diff := cmp.Diff([]topologytest.Series{want}, named); diff != "" {
		t.Errorf("overflow rows (-want +got):\n%s", diff)
	}
}

func TestAnUntimedSpanOfAnOldCatchUpBatchIsNotLostAsLate(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(base.Add(200*time.Second), base.Add(200*time.Second), func() {})
	h.batch(base.Add(201*time.Second), base.Add(100*time.Second), func() {
		untimed := frontendToCart(base, httpOperation("GET /"), false)
		untimed.Interval = eventtime.Interval{}
		h.traffic.RecordCall(frontendCart, cartNode, untimed)
	})

	stats := h.traffic.Stats()
	got := [2]uint64{stats.Subjects.LateDropped, stats.Subjects.OnTime + stats.Subjects.LateAccepted}
	if diff := cmp.Diff([2]uint64{0, 1}, got); diff != "" {
		t.Errorf("[late dropped, accepted] (-want +got):\n%s", diff)
	}
}

func TestAHandlePastTheLimitsIsAWiringPanic(t *testing.T) {
	h := newHarness(t, testLimits())
	h.begin(base.Add(5*time.Second), base.Add(5*time.Second))
	defer func() {
		message, wiring := recover().(string)
		if !wiring || !strings.HasPrefix(message, wiringPrefix) {
			t.Errorf("panic = %q, want a wiring panic starting with %q", message, wiringPrefix)
		}
	}()
	h.traffic.RecordCall(handle.Edge(testEdges), cartNode, frontendToCart(base.Add(time.Second), httpOperation("GET /"), false))
}

type countingSink struct {
	rows int
}

func (s *countingSink) Open(time.Time, time.Time, bool, traffic.Pause) {}

func (s *countingSink) Row(traffic.Row) {
	s.rows++
}

func (s *countingSink) Close() {}

func mallocs() uint64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.Mallocs
}

func TestRetiringWindowsDoesNotAllocateARowPerSeries(t *testing.T) {
	sink := &countingSink{}
	built, err := traffic.New(testLimits(), sink, nil)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	built.Continuity = topologytest.KnownSince(base.Add(-longKnown))
	h := &harness{t: t, traffic: built}
	h.begin(base.Add(5*time.Second), base.Add(5*time.Second))
	for edge := range testEdges {
		built.RecordCall(handle.Edge(edge), cartNode, frontendToCart(base.Add(time.Second), httpOperation("GET /"), false))
	}
	built.End()
	heartbeat := batch.Heartbeat(batch.AtOnce(base.Add(flushAhead)))

	before := mallocs()
	built.Begin(&heartbeat, false)
	built.End()
	allocated := mallocs() - before

	if sink.rows < 2*testEdges || allocated >= uint64(sink.rows) {
		t.Errorf("retiring windows made %d allocations for %d rows, want fewer than one per row", allocated, sink.rows)
	}
}
