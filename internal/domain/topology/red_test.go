package topology_test

import (
	stdcmp "cmp"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

const (
	redWindow       = 10 * time.Second
	redFlushAhead   = time.Hour
	redSeed         = 6
	redScenarios    = 300
	redCallsMax     = 80
	redWindowsSpan  = 6
	redFailOneIn    = 4
	redMaxDisplaced = 5 * time.Second
	redBatchMax     = 7
	redReceiveLag   = 2 * time.Second
	redLatencyMax   = 2 * time.Second
	redNetwork      = 70 * time.Millisecond
)

func knownSince() topology.Continuity {
	longAgo := telemetrytest.Epoch().Add(-redFlushAhead)
	return topology.Continuity{
		Since: longAgo,
		Heard: longAgo,
	}
}

func loggedBuilder(t *testing.T, limits *topology.Limits) (*topology.Builder, *topologytest.WindowLog) {
	t.Helper()
	log := &topologytest.WindowLog{}
	builder := newTestBuilder(t, limits, topology.WithWindowSink(log), topology.WithIncompleteSink(log))
	builder.Continue(knownSince())
	return builder, log
}

func receivedAt(t *testing.T, at time.Time, spans ...span.Span) batch.Batch {
	t.Helper()
	received, err := batch.New(spans, at)
	if err != nil {
		t.Fatalf("batch.New: %v", err)
	}
	return received
}

func flush(builder *topology.Builder, from time.Time) {
	builder.Apply(new(batch.Heartbeat(batch.AtOnce(from.Add(redFlushAhead)))))
}

func redOf(stats red.WindowStats) red.WindowStats {
	return red.WindowStats{
		StartUnixNano:  stats.StartUnixNano,
		Kind:           stats.Kind,
		Requests:       stats.Requests,
		Failed:         stats.Failed,
		LatencySamples: stats.LatencySamples,
	}
}

type subjectRED struct {
	Live  red.WindowStats
	Final red.WindowStats
}

func edgeRED(t *testing.T, snapshot *topology.Snapshot, caller, callee string) subjectRED {
	t.Helper()
	for i := range snapshot.Edges {
		found := &snapshot.Edges[i]
		if found.Source == node(caller).ID && found.Target == node(callee).ID {
			return subjectRED{Live: redOf(found.Live), Final: redOf(found.Final)}
		}
	}
	t.Fatalf("edge %s → %s is not in the snapshot", caller, callee)
	return subjectRED{}
}

func nodeRED(t *testing.T, snapshot *topology.Snapshot, service string) subjectRED {
	t.Helper()
	for i := range snapshot.Nodes {
		if found := &snapshot.Nodes[i]; found.ID == node(service).ID {
			return subjectRED{Live: redOf(found.Live), Final: redOf(found.Final)}
		}
	}
	t.Fatalf("node %s is not in the snapshot", service)
	return subjectRED{}
}

func threeCallsOneFailed(t *testing.T, end time.Time) []span.Span {
	t.Helper()
	return slices.Concat(
		topologytest.TimedPair(t, 1, "frontend", "cart", end, false),
		topologytest.TimedPair(t, 2, "frontend", "cart", end, true),
		topologytest.TimedPair(t, 3, "frontend", "cart", end, false),
	)
}

func TestSnapshotShowsLiveREDAfterFireAndFinalREDAfterTheWindowCloses(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	builder.Apply(new(receivedAt(t, start.Add(2*time.Second), threeCallsOneFailed(t, start.Add(time.Second))...)))
	summary := red.WindowStats{StartUnixNano: start.UnixNano(), Requests: 3, Failed: 1, LatencySamples: 3}
	live, final := summary, summary
	live.Kind, final.Kind = red.PaneEarly, red.PaneOnTime
	steps := []struct {
		Name string
		Args func()
		Want subjectRED
	}{
		{
			Name: "apply alone shows no summary",
			Args: func() {},
		},
		{
			Name: "fire shows the open window as live",
			Args: builder.Fire,
			Want: subjectRED{Live: live},
		},
		{
			Name: "closing the window moves the summary to final and clears live",
			Args: func() { flush(builder, start) },
			Want: subjectRED{Final: final},
		},
	}
	for _, step := range steps {
		step.Args()
		snapshot := builder.Snapshot()
		if diff := cmp.Diff(step.Want, edgeRED(t, snapshot, "frontend", "cart")); diff != "" {
			t.Errorf("%s: edge RED mismatch (-want +got):\n%s", step.Name, diff)
		}
		if diff := cmp.Diff(step.Want, nodeRED(t, snapshot, "cart")); diff != "" {
			t.Errorf("%s: served RED of the callee mismatch (-want +got):\n%s", step.Name, diff)
		}
		if diff := cmp.Diff(subjectRED{}, nodeRED(t, snapshot, "frontend")); diff != "" {
			t.Errorf("%s: the caller served nothing (-want +got):\n%s", step.Name, diff)
		}
	}
}

func TestRevisionMovesWithREDButNotWithTheWatermark(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	type check struct {
		Revision       uint64
		GeneratedAt    time.Time
		WatermarkMoved bool
	}
	var lastWatermark time.Time
	observe := func() check {
		snapshot := builder.Snapshot()
		moved := !snapshot.Watermark.Equal(lastWatermark)
		lastWatermark = snapshot.Watermark
		return check{Revision: snapshot.Revision, GeneratedAt: snapshot.GeneratedAt, WatermarkMoved: moved}
	}
	steps := []struct {
		Name string
		Args func()
		Want check
	}{
		{
			Name: "a new edge moves the revision",
			Args: func() {
				builder.Apply(new(receivedAt(t, start.Add(time.Second), threeCallsOneFailed(t, start.Add(time.Second))...)))
			},
			Want: check{Revision: 1, GeneratedAt: start.Add(time.Second), WatermarkMoved: true},
		},
		{
			Name: "a live summary moves the revision, dated by the newest batch",
			Args: builder.Fire,
			Want: check{Revision: 2, GeneratedAt: start.Add(time.Second)},
		},
		{
			Name: "a heartbeat that closes no window moves only the watermark",
			Args: func() {
				builder.Apply(new(batch.Heartbeat(batch.AtOnce(start.Add(5 * time.Second)))))
			},
			Want: check{Revision: 2, GeneratedAt: start.Add(time.Second), WatermarkMoved: true},
		},
		{
			Name: "fire with the same live summary moves nothing",
			Args: builder.Fire,
			Want: check{Revision: 2, GeneratedAt: start.Add(time.Second)},
		},
		{
			Name: "a final summary moves the revision",
			Args: func() { flush(builder, start) },
			Want: check{Revision: 3, GeneratedAt: start.Add(redFlushAhead), WatermarkMoved: true},
		},
		{
			Name: "a snapshot with nothing new keeps the revision",
			Args: func() {},
			Want: check{Revision: 3, GeneratedAt: start.Add(redFlushAhead)},
		},
	}
	for _, step := range steps {
		step.Args()
		if diff := cmp.Diff(step.Want, observe()); diff != "" {
			t.Errorf("%s: mismatch (-want +got):\n%s", step.Name, diff)
		}
	}
}

func TestSnapshotCarriesTheWindowSizeAndTheWatermark(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	type diagnostics struct {
		WindowSize     time.Duration
		Watermark      time.Time
		WatermarkKnown bool
	}
	view := func(snapshot *topology.Snapshot) diagnostics {
		return diagnostics{snapshot.WindowSize, snapshot.Watermark, snapshot.WatermarkKnown}
	}
	if diff := cmp.Diff(diagnostics{WindowSize: redWindow}, view(builder.Snapshot())); diff != "" {
		t.Errorf("before any batch (-want +got):\n%s", diff)
	}
	start := telemetrytest.Epoch()
	builder.Apply(new(receivedAt(t, start.Add(time.Minute), topologytest.TimedPair(t, 1, "frontend", "cart", start.Add(time.Minute), false)...)))
	want := diagnostics{
		WindowSize:     redWindow,
		Watermark:      start.Add(time.Minute - builderLimits().Windows.Delay),
		WatermarkKnown: true,
	}
	if diff := cmp.Diff(want, view(builder.Snapshot())); diff != "" {
		t.Errorf("after a batch (-want +got):\n%s", diff)
	}
}

func TestStructureChangesOnlyWithANewNodeOrEdge(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	steps := []struct {
		Name     string
		Args     func()
		Snapshot bool
		Want     bool
	}{
		{
			Name: "nothing yet",
			Args: func() {},
			Want: false,
		},
		{
			Name: "a new edge and its nodes",
			Args: func() {
				builder.Apply(new(receivedAt(t, start, topologytest.TimedPair(t, 1, "frontend", "cart", start, false)...)))
			},
			Want: true,
		},
		{
			Name:     "a snapshot publishes the structure",
			Args:     func() {},
			Snapshot: true,
			Want:     false,
		},
		{
			Name: "more calls on a known edge and a live summary are not structure",
			Args: func() {
				builder.Apply(new(receivedAt(t, start, topologytest.TimedPair(t, 2, "frontend", "cart", start, true)...)))
				builder.Fire()
			},
			Want: false,
		},
		{
			Name: "a new caller node alone is structure",
			Args: func() {
				builder.Apply(new(receivedAt(t, start, telemetrytest.Client(t, 3, 1, "checkout", nil))))
			},
			Want: true,
		},
		{
			Name: "a new edge between published nodes is structure",
			Args: func() {
				builder.Snapshot()
				builder.Apply(new(receivedAt(t, start, topologytest.TimedPair(t, 4, "cart", "frontend", start, false)...)))
			},
			Want: true,
		},
	}
	for _, step := range steps {
		step.Args()
		if step.Snapshot {
			builder.Snapshot()
		}
		if got := builder.StructureChanged(); got != step.Want {
			t.Errorf("%s: StructureChanged() = %v, want %v", step.Name, got, step.Want)
		}
	}
}

func TestTheWindowSinkSeesSubjectAndOperationRows(t *testing.T) {
	builder, log := loggedBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	builder.Apply(new(receivedAt(t, start.Add(time.Second), threeCallsOneFailed(t, start.Add(time.Second))...)))
	flush(builder, start)

	frontend, cart := telemetrytest.Service("frontend"), telemetrytest.Service("cart")
	edge := topologytest.Series{
		Kind:    traffic.SeriesSubject,
		Subject: traffic.SubjectEdge,
		Caller:  frontend,
		Callee:  cart,
	}
	served := topologytest.Series{
		Kind:    traffic.SeriesSubject,
		Subject: traffic.SubjectNode,
		Callee:  cart,
	}
	latency := topologytest.LatencyBins(t, topologytest.TimedLatency, topologytest.TimedLatency, topologytest.TimedLatency)
	row := func(series topologytest.Series, requests, failed uint64, latency []byte) topologytest.LoggedRow {
		return topologytest.LoggedRow{
			From:   start,
			Series: series,
			Counts: red.Counts{
				Requests: requests,
				Failed:   failed,
			},
			Latency: latency,
		}
	}
	of := func(subject topologytest.Series, name string) topologytest.Series {
		subject.Kind = traffic.SeriesOperation
		subject.Operation = operation.Operation{
			Protocol: operation.ProtocolHTTP,
			Name:     name,
		}
		return subject
	}
	want := []topologytest.LoggedRow{
		row(edge, 3, 1, latency),
		row(served, 3, 1, latency),
		row(of(edge, "POST /cart"), 1, 0, nil),
		row(of(edge, "GET /checkout"), 1, 1, nil),
		row(of(edge, "GET /cart"), 1, 0, nil),
		row(of(served, "POST /cart"), 1, 0, nil),
		row(of(served, "GET /checkout"), 1, 1, nil),
		row(of(served, "GET /cart"), 1, 0, nil),
	}
	sortRows := cmpopts.SortSlices(func(a, b topologytest.LoggedRow) int {
		return stdcmp.Or(
			stdcmp.Compare(a.Series.Kind, b.Series.Kind),
			stdcmp.Compare(a.Series.Subject, b.Series.Subject),
			stdcmp.Compare(a.Series.Operation.Name, b.Series.Operation.Name),
		)
	})
	if diff := cmp.Diff(want, log.Rows(), sortRows); diff != "" {
		t.Errorf("rows mismatch (-want +got):\n%s", diff)
	}
	snapshot := builder.Snapshot()
	final := subjectRED{Final: red.WindowStats{
		StartUnixNano:  start.UnixNano(),
		Kind:           red.PaneOnTime,
		Requests:       3,
		Failed:         1,
		LatencySamples: 3,
	}}
	shown := []subjectRED{edgeRED(t, snapshot, "frontend", "cart"), nodeRED(t, snapshot, "cart")}
	if diff := cmp.Diff([]subjectRED{final, final}, shown); diff != "" {
		t.Errorf("[edge, node] finals mismatch (-want +got):\n%s", diff)
	}
}

func TestBuilderWithoutAWindowSinkStillClosesWindows(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	builder.Apply(new(receivedAt(t, start.Add(time.Second), threeCallsOneFailed(t, start.Add(time.Second))...)))
	flush(builder, start)
	snapshot := builder.Snapshot()
	if got := snapshot.TrafficStats.Finals; got == 0 {
		t.Fatalf("no final panes were counted: %+v", snapshot.TrafficStats)
	}
	if got := edgeRED(t, snapshot, "frontend", "cart").Final.Requests; got != 3 {
		t.Errorf("final requests = %d, want 3", got)
	}
}

type redCall struct {
	Trace  uint64
	Caller string
	Callee string
	End    time.Time
	Worked time.Duration
	Failed bool
}

func (c *redCall) waited() time.Duration {
	return c.Worked + redNetwork
}

func (c *redCall) spans(t *testing.T) []span.Span {
	t.Helper()
	pair := topologytest.TimedPair(t, c.Trace, c.Caller, c.Callee, c.End, c.Failed)
	pair[0].Interval = topologytest.Lasting(c.waited(), c.End)
	pair[1].Interval = topologytest.Lasting(c.Worked, c.End)
	return pair
}

func redScenario(rng *rand.Rand) []redCall {
	calls := make([]redCall, 1+rng.IntN(redCallsMax))
	displaced := make(map[uint64]time.Time, len(calls))
	for i := range calls {
		caller := topologytest.RandomService(rng)
		callee := topologytest.RandomService(rng)
		end := telemetrytest.Epoch().Add(time.Duration(rng.Int64N(int64(redWindowsSpan * redWindow))))
		calls[i] = redCall{
			Trace:  uint64(i + 1),
			Caller: caller,
			Callee: callee,
			End:    end,
			Worked: time.Duration(rng.Int64N(int64(redLatencyMax))),
			Failed: rng.IntN(redFailOneIn) == 0,
		}
		displaced[calls[i].Trace] = end.Add(time.Duration(rng.Int64N(int64(redMaxDisplaced))))
	}
	slices.SortFunc(calls, func(a, b redCall) int {
		return displaced[a.Trace].Compare(displaced[b.Trace])
	})
	return calls
}

func redBatches(t *testing.T, rng *rand.Rand, calls []redCall) []batch.Batch {
	t.Helper()
	var (
		batches []batch.Batch
		latest  time.Time
	)
	for len(calls) > 0 {
		size := min(len(calls), 1+rng.IntN(redBatchMax))
		spans := make([]span.Span, 0, 2*size)
		for i := range calls[:size] {
			spans = append(spans, calls[i].spans(t)...)
			latest = later(latest, calls[i].End)
		}
		latest = latest.Add(time.Duration(rng.Int64N(int64(redReceiveLag))))
		batches = append(batches, receivedAt(t, latest, spans...))
		calls = calls[size:]
	}
	return batches
}

func later(first, second time.Time) time.Time {
	if second.After(first) {
		return second
	}
	return first
}

type redKey struct {
	Series topologytest.Series
	Start  int64
}

type redRow struct {
	Requests, Failed uint64
	Latency          []byte
}

type redTruth struct {
	Row       redRow
	Latencies []time.Duration
}

func windowStart(at time.Time) int64 {
	return at.Truncate(redWindow).UnixNano()
}

func oracleRED(t *testing.T, calls []redCall) map[redKey]redRow {
	t.Helper()
	truth := make(map[redKey]redTruth)
	add := func(series topologytest.Series, current *redCall, latencies ...time.Duration) {
		key := redKey{Series: series, Start: windowStart(current.End)}
		counted := truth[key]
		counted.Row.Requests++
		if current.Failed {
			counted.Row.Failed++
		}
		counted.Latencies = append(counted.Latencies, latencies...)
		truth[key] = counted
	}
	for i := range calls {
		current := &calls[i]
		caller, callee := telemetrytest.Service(current.Caller), telemetrytest.Service(current.Callee)
		name := topologytest.OperationOf(current.Trace)
		edge := topologytest.Series{
			Kind:    traffic.SeriesSubject,
			Subject: traffic.SubjectEdge,
			Caller:  caller,
			Callee:  callee,
		}
		served := topologytest.Series{
			Kind:    traffic.SeriesSubject,
			Subject: traffic.SubjectNode,
			Callee:  callee,
		}
		add(edge, current, current.waited())
		add(served, current, current.Worked)
		for _, subject := range []topologytest.Series{edge, served} {
			subject.Kind = traffic.SeriesOperation
			subject.Operation = operation.Operation{
				Protocol: operation.ProtocolHTTP,
				Name:     name,
			}
			add(subject, current)
		}
	}
	return lo.MapEntries(truth, func(key redKey, counted redTruth) (redKey, redRow) {
		if len(counted.Latencies) > 0 {
			counted.Row.Latency = topologytest.LatencyBins(t, counted.Latencies...)
		}
		return key, counted.Row
	})
}

func countedBySeries(rows []topologytest.LoggedRow) map[redKey]redRow {
	got := make(map[redKey]redRow, len(rows))
	for i := range rows {
		row := &rows[i]
		key := redKey{
			Series: row.Series,
			Start:  row.From.UnixNano(),
		}
		counted := got[key]
		counted.Requests += row.Counts.Requests
		counted.Failed += row.Counts.Failed
		counted.Latency = append(counted.Latency, row.Latency...)
		got[key] = counted
	}
	return got
}

func TestTheRowsMatchTheOracle(t *testing.T) {
	rng := rand.New(rand.NewPCG(redSeed, redSeed))
	for scenario := range redScenarios {
		builder, log := loggedBuilder(t, builderLimits())
		calls := redScenario(rng)
		for _, received := range redBatches(t, rng, calls) {
			builder.Apply(&received)
			if rng.IntN(2) == 0 {
				builder.Fire()
			}
		}
		flush(builder, telemetrytest.Epoch().Add(redWindowsSpan*redWindow))
		if diff := cmp.Diff(oracleRED(t, calls), countedBySeries(log.Rows())); diff != "" {
			t.Fatalf("scenario %d: rows differ from the recount of true calls (-want +got):\n%s", scenario, diff)
		}
		checkFlushedAccounting(t, scenario, builder.Snapshot())
	}
}

func checkFlushedAccounting(t *testing.T, scenario int, snapshot *topology.Snapshot) {
	t.Helper()
	var graphEvents uint64
	for i := range snapshot.Edges {
		graphEvents += snapshot.Edges[i].Calls
	}
	for i := range snapshot.Nodes {
		graphEvents += snapshot.Nodes[i].Served
	}
	stats := &snapshot.TrafficStats
	type accounting struct {
		SubjectsOffered, OperationsOffered      uint64
		OperationSeries, OverflowSeries, Sketch int
		SubjectSeries, RegisteredOperations     int
	}
	want := accounting{SubjectsOffered: graphEvents, OperationsOffered: graphEvents}
	got := accounting{
		SubjectsOffered:      stats.Subjects.Offered,
		OperationsOffered:    stats.Operations.Offered + stats.Overflow.Offered,
		SubjectSeries:        stats.Subjects.Series,
		OperationSeries:      stats.Operations.Series,
		OverflowSeries:       stats.Overflow.Series,
		Sketch:               stats.Sketch.InUse,
		RegisteredOperations: stats.Cardinality.Operations,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("scenario %d: I10–I12 after the flush (-want +got):\n%s", scenario, diff)
	}
}

func TestSnapshotMatchesSummariesByHandleNotByPosition(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	builder.Apply(new(receivedAt(t, start.Add(time.Second), slices.Concat(
		threeCallsOneFailed(t, start.Add(time.Second)),
		topologytest.TimedPair(t, 4, "cart", "checkout", start.Add(time.Second), false),
	)...)))
	builder.Fire()
	snapshot := builder.Snapshot()
	type requests struct {
		FrontendCart, CartCheckout, Cart, Checkout uint64
	}
	got := requests{
		FrontendCart: edgeRED(t, snapshot, "frontend", "cart").Live.Requests,
		CartCheckout: edgeRED(t, snapshot, "cart", "checkout").Live.Requests,
		Cart:         nodeRED(t, snapshot, "cart").Live.Requests,
		Checkout:     nodeRED(t, snapshot, "checkout").Live.Requests,
	}
	if diff := cmp.Diff(requests{FrontendCart: 3, CartCheckout: 1, Cart: 3, Checkout: 1}, got); diff != "" {
		t.Errorf("summaries reached the wrong subjects (-want +got):\n%s", diff)
	}
}

func TestWindowsAreAFunctionOfTheJournal(t *testing.T) {
	rng := rand.New(rand.NewPCG(redSeed, redSeed+1))
	for scenario := range redScenarios {
		journal := redBatches(t, rng, redScenario(rng))
		fireEvery := 1 + rng.IntN(len(journal))
		type closed struct {
			Windows []topologytest.LoggedWindow
			Nodes   []topology.NodeView
			Edges   []topology.EdgeView
		}
		replay := func(fires func(index int) bool) closed {
			builder, log := loggedBuilder(t, builderLimits())
			for index, received := range journal {
				builder.Apply(&received)
				if fires(index) {
					builder.Fire()
				}
			}
			flush(builder, telemetrytest.Epoch().Add(redWindowsSpan*redWindow))
			snapshot := builder.Snapshot()
			return closed{
				Windows: log.Windows,
				Nodes:   snapshot.Nodes,
				Edges:   snapshot.Edges,
			}
		}
		never := replay(func(int) bool { return false })
		sometimes := replay(func(index int) bool { return index%fireEvery == 0 })
		if diff := cmp.Diff(never, sometimes); diff != "" {
			t.Fatalf("scenario %d: Fire every %d batches changed the windows (-never +sometimes):\n%s",
				scenario, fireEvery, diff)
		}
	}
}
