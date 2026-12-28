package traffic_test

import (
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	windowSize    = 10 * time.Second
	delay         = 30 * time.Second
	lateness      = 30 * time.Second
	slackWindows  = 2
	earlyPeriod   = time.Second
	testNodes     = 8
	testEdges     = 8
	testSeries    = 64
	perService    = 3
	sketchEntries = 4 * sketch.MaxEntriesPerSketch
	flushAhead    = time.Hour
	callLatency   = 5 * time.Millisecond
	longKnown     = 24 * time.Hour
	pairingTTL    = 10 * time.Second

	frontendNode = handle.Node(0)
	cartNode     = handle.Node(1)
	frontendCart = handle.Edge(0)
)

var base = telemetrytest.Epoch()

func at(second int) time.Time {
	return telemetrytest.At(second)
}

func second(moment time.Time) int {
	return int(moment.Sub(base) / time.Second)
}

func testLimits() *traffic.Limits {
	return &traffic.Limits{
		Windows:         stream.Config{Size: windowSize, Delay: delay, AllowedLateness: lateness, SlackWindows: slackWindows},
		EarlyFirePeriod: earlyPeriod,
		MaxNodes:        testNodes,
		MaxEdges:        testEdges,
		MaxSeries:       testSeries,
		MaxPerService:   perService,
		SketchEntries:   sketchEntries,
		PairingTTL:      pairingTTL,
	}
}

type harness struct {
	t       *testing.T
	traffic *traffic.Traffic
	log     *topologytest.WindowLog
}

func newHarness(t *testing.T, limits *traffic.Limits) *harness {
	t.Helper()
	log := &topologytest.WindowLog{}
	built, err := traffic.New(limits, log, log)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	built.Continuity = traffic.Continuity{
		Since: base.Add(-longKnown),
		Heard: base,
	}
	return &harness{
		t:       t,
		traffic: built,
		log:     log,
	}
}

func harnessInto(t *testing.T, sink traffic.WindowSink) *harness {
	t.Helper()
	built, err := traffic.New(testLimits(), sink, nil)
	if err != nil {
		t.Fatalf("traffic.New: %v", err)
	}
	built.Continuity = topologytest.KnownSince(base.Add(-longKnown))
	return &harness{
		t:       t,
		traffic: built,
	}
}

func endingAt(t *testing.T, end time.Time) span.Span {
	t.Helper()
	return telemetrytest.MustSpan(t, telemetrytest.ValidResource(), new(telemetrytest.FieldsWith(func(f *span.Fields) {
		f.SpanID = ids.SpanID{1}
		f.Start = uint64(end.Add(-callLatency).UnixNano())
		f.End = uint64(end.UnixNano())
	})))
}

func batchEnding(t *testing.T, receivedAt, latest time.Time) batch.Batch {
	t.Helper()
	received, err := batch.New([]span.Span{endingAt(t, latest)}, receivedAt)
	if err != nil {
		t.Fatalf("batch.New: %v", err)
	}
	return received
}

func (h *harness) begin(receivedAt, latest time.Time) {
	h.t.Helper()
	received := batchEnding(h.t, receivedAt, latest)
	h.traffic.Continuity.Follow(&received, true)
	h.traffic.Begin(&received, false)
}

func (h *harness) batch(receivedAt, latest time.Time, record func()) {
	h.t.Helper()
	h.begin(receivedAt, latest)
	record()
	h.traffic.End()
}

func (h *harness) heartbeat(at time.Time) {
	h.traffic.Begin(new(batch.Heartbeat(batch.AtOnce(at))), false)
	h.traffic.End()
}

func (h *harness) hear(seconds ...int) {
	h.t.Helper()
	for _, each := range seconds {
		h.batch(at(each), at(each), func() {})
	}
}

func (h *harness) flush() {
	h.heartbeat(base.Add(flushAhead))
}

func timed(end time.Time) eventtime.Interval {
	return topologytest.Lasting(callLatency, end)
}

func httpOperation(name string) operation.Operation {
	return operation.Operation{Protocol: operation.ProtocolHTTP, Name: name}
}

func frontendToCart(at time.Time, op operation.Operation, failed bool) *call.Call {
	return &call.Call{
		Caller:    telemetrytest.Service("frontend"),
		Callee:    telemetrytest.Service("cart"),
		Failed:    failed,
		Interval:  timed(at),
		Operation: op,
	}
}

func (h *harness) call(at time.Time, op operation.Operation, failed bool) {
	h.traffic.RecordCall(frontendCart, cartNode, frontendToCart(at, op, failed))
}

func servedBy(t *testing.T, service string, at time.Time, op operation.Operation) *span.Span {
	t.Helper()
	served := telemetrytest.Server(t, 1, 2, service, nil)
	served.Interval, served.Operation = timed(at), op
	return &served
}

func (h *harness) rowsOf(kind traffic.SeriesKind) []topologytest.LoggedRow {
	return lo.Filter(h.log.Rows(), func(row topologytest.LoggedRow, _ int) bool {
		return row.Series.Kind == kind
	})
}

func edgeSeries(kind traffic.SeriesKind) topologytest.Series {
	return topologytest.Series{
		Kind:    kind,
		Subject: traffic.SubjectEdge,
		Caller:  telemetrytest.Service("frontend"),
		Callee:  telemetrytest.Service("cart"),
	}
}

func operationSeries(subject *topologytest.Series, op operation.Operation) topologytest.Series {
	series := *subject
	series.Kind, series.Operation = traffic.SeriesOperation, op
	return series
}
