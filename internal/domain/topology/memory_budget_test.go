package topology_test

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	filledNodes          = 16
	filledFanOut         = 2
	filledEdges          = filledNodes * filledFanOut
	filledPending        = 1 << 12
	filledTombstones     = 1 << 11
	filledSeries         = 128
	filledOperationsEach = 8
	filledSketchEntries  = 1 << 12
	filledWindows        = 7
	filledCallsPerCell   = 16
	filledCells          = filledWindows * filledEdges
	filledRounds         = 2
	filledRoundGap       = 2 * time.Minute
	filledEndLead        = time.Millisecond
	filledClockAge       = time.Duration(1) << 62
	filledSecondFraction = time.Second - time.Nanosecond
	filledEarliestStart  = 1
	skewedPending        = 1 << 14
	skewedSketchEntries  = 1 << 11
	fewestTombstones     = 1
	fewestPending        = 1
	fewPending           = 16
	skewedTombstones     = 1 << 14
	defaultRatioPending  = 1 << 10
	defaultRatioOneTo    = 10
	addedEntries         = 1 << 12
	filledFailOneIn      = 4
	filledNameDigits     = 8
	filledCalleeSpanID   = 2
	filledWindowSize     = 10 * time.Second
)

type filledCall struct {
	trace     uint64
	caller    int
	callee    int
	start     uint64
	end       time.Time
	operation int
	failed    bool
}

type filledPlan struct {
	callsPerCell int
}

type filledShape struct {
	Pending, Tombstones, Nodes, Edges, Series, SketchEntries int
}

func filledLimits() *topology.Limits {
	limits := builderLimits()
	limits.MaxPending, limits.MaxTombstones = filledPending, filledTombstones
	limits.MaxNodes, limits.MaxEdges = filledNodes, filledEdges
	limits.MaxSeries, limits.MaxOperationsPerService = filledSeries, filledOperationsEach
	limits.SketchEntries = filledSketchEntries
	return limits
}

func longestOperation(owner, index int) operation.Operation {
	prefix := fmt.Sprintf("%0*d", filledNameDigits, owner*filledOperationsEach+index)
	return operation.Operation{
		Protocol: operation.ProtocolHTTP,
		Name:     prefix + strings.Repeat("x", operation.MaxNameBytes-len(prefix)),
	}
}

func filledHalf(tb testing.TB, spanKind kind.Kind, service int, observed *filledCall) span.Span {
	tb.Helper()
	fields := span.Fields{
		TraceID: telemetrytest.NumberedTrace(observed.trace),
		SpanID:  ids.SpanID{telemetrytest.CallerSpanID},
		Kind:    spanKind,
	}
	if spanKind == kind.Server {
		fields.SpanID, fields.ParentSpanID = ids.SpanID{filledCalleeSpanID}, ids.SpanID{telemetrytest.CallerSpanID}
	}
	half := telemetrytest.MustSpan(tb, telemetrytest.WorstResource(service), &fields)
	half.Interval = eventtime.FromUnixNanos(observed.start, unixNanos(observed.end))
	half.Operation = longestOperation(observed.callee, observed.operation)
	half.Failed = observed.failed && spanKind == kind.Server
	return half
}

func unixNanos(at time.Time) uint64 {
	return uint64(at.UnixNano())
}

func planFor(limits *topology.Limits) filledPlan {
	return filledPlan{
		callsPerCell: max(filledCallsPerCell, (limits.MaxTombstones+filledCells-1)/filledCells),
	}
}

func (p filledPlan) calls() int {
	return filledCells * p.callsPerCell
}

func (p filledPlan) spreadStart(end time.Time, variant int) uint64 {
	return filledEarliestStart + (unixNanos(end)-filledEarliestStart)/uint64(p.callsPerCell)*uint64(variant)
}

func (p filledPlan) roundCalls(round int, at time.Time) []filledCall {
	return lo.Times(p.calls(), func(index int) filledCall {
		variant := index % p.callsPerCell
		edge := index / p.callsPerCell % filledEdges
		window := index / (p.callsPerCell * filledEdges)
		caller := edge / filledFanOut
		end := at.Add(-time.Duration(window)*filledWindowSize - filledEndLead)
		return filledCall{
			trace:     uint64(round*p.calls() + index),
			caller:    caller,
			callee:    (caller + edge%filledFanOut + 1) % filledNodes,
			start:     p.spreadStart(end, variant),
			end:       end,
			operation: variant % filledOperationsEach,
			failed:    index%filledFailOneIn == 0,
		}
	})
}

func (p filledPlan) round(tb testing.TB, round int, at time.Time) batch.Batch {
	tb.Helper()
	spans := lo.FlatMap(p.roundCalls(round, at), func(observed filledCall, _ int) []span.Span {
		return []span.Span{
			filledHalf(tb, kind.Client, observed.caller, &observed),
			filledHalf(tb, kind.Server, observed.callee, &observed),
		}
	})
	received, err := batch.New(spans, at)
	if err != nil {
		tb.Fatalf("batch.New: %v", err)
	}
	return received
}

func (p filledPlan) pendingHalves(tb testing.TB, pending int, at time.Time) batch.Batch {
	tb.Helper()
	spans := lo.Times(pending, func(index int) span.Span {
		return filledHalf(tb, kind.Client, index%filledNodes, &filledCall{
			trace:     uint64(filledRounds*p.calls() + index),
			callee:    index % filledNodes,
			start:     filledEarliestStart,
			end:       at.Add(-filledEndLead),
			operation: index % filledOperationsEach,
		})
	})
	received, err := batch.New(spans, at)
	if err != nil {
		tb.Fatalf("batch.New: %v", err)
	}
	return received
}

func matcherLimits(pending, tombstones int) *topology.Limits {
	limits := filledLimits()
	limits.MaxPending, limits.MaxTombstones = pending, tombstones
	return limits
}

func skewedTowardPending() *topology.Limits {
	limits := matcherLimits(skewedPending, fewestTombstones)
	limits.SketchEntries = skewedSketchEntries
	return limits
}

func filledBuilder(tb testing.TB, limits *topology.Limits) *topology.Builder {
	tb.Helper()
	builder, err := topology.NewBuilder(limits, telemetrytest.Epoch())
	if err != nil {
		tb.Fatalf("NewBuilder: %v", err)
	}
	builder.Apply(new(batch.Heartbeat(batch.AtOnce(telemetrytest.Epoch()))))
	plan := planFor(limits)
	var at time.Time
	for round := range filledRounds {
		at = telemetrytest.Epoch().Add(filledClockAge + time.Duration(round+1)*filledRoundGap + filledSecondFraction)
		builder.Apply(new(plan.round(tb, round, at)))
		builder.Fire()
	}
	builder.Apply(new(plan.pendingHalves(tb, limits.MaxPending, at)))
	builder.Fire()
	return builder
}

func sectionBytes(image []byte) map[checkpoint.Tag]int64 {
	_, parts := sections(image)
	return lo.SliceToMap(parts, func(part []byte) (checkpoint.Tag, int64) {
		return checkpoint.Tag(part[0]), int64(len(part))
	})
}

func shapeOf(builder *topology.Builder) filledShape {
	snapshot := builder.Snapshot()
	return filledShape{
		Pending:       builder.Matcher.Pending.Len(),
		Tombstones:    builder.Matcher.Tombstones.Size,
		Nodes:         len(snapshot.Nodes),
		Edges:         len(snapshot.Edges),
		Series:        snapshot.TrafficStats.Operations.Series,
		SketchEntries: snapshot.TrafficStats.Sketch.InUse,
	}
}

func limitShape(limits *topology.Limits) filledShape {
	return filledShape{
		Pending:       limits.MaxPending,
		Tombstones:    limits.MaxTombstones,
		Nodes:         limits.MaxNodes,
		Edges:         limits.MaxEdges,
		Series:        limits.MaxSeries,
		SketchEntries: limits.SketchEntries,
	}
}

func filledTB(tb testing.TB, limits *topology.Limits) *topology.Builder {
	tb.Helper()
	builder := filledBuilder(tb, limits)
	if diff := cmp.Diff(limitShape(limits), shapeOf(builder)); diff != "" {
		tb.Fatalf("filled builder (-want +got):\n%s", diff)
	}
	return builder
}

func graphLimits(nodes, edges int) *topology.Limits {
	limits := builderLimits()
	limits.MaxNodes, limits.MaxEdges = nodes, edges
	return limits
}

func worstGraphTB(tb testing.TB, limits *topology.Limits) *topology.Builder {
	tb.Helper()
	builder, err := topology.NewBuilder(limits, telemetrytest.Epoch())
	if err != nil {
		tb.Fatalf("NewBuilder: %v", err)
	}
	services := lo.Times(limits.MaxNodes, telemetrytest.WorstService)
	calls := lo.Times(limits.MaxEdges, func(index int) call.Call {
		return call.Call{
			Caller: services[index%limits.MaxNodes],
			Callee: services[(index/limits.MaxNodes+index+1)%limits.MaxNodes],
		}
	})
	builder.Graph.Begin(telemetrytest.Epoch(), false)
	builder.Graph.Apply(&graph.Change{
		Services: services,
		Calls:    calls,
	})
	if nodes, edges := len(builder.Graph.Nodes), len(builder.Graph.Edges); nodes != limits.MaxNodes || edges != limits.MaxEdges {
		tb.Fatalf("filled %d nodes and %d edges, want %d and %d", nodes, edges, limits.MaxNodes, limits.MaxEdges)
	}
	markEverythingAt(builder.Graph, math.MaxUint32)
	countToTheLargest(builder.Graph)
	return builder
}

func markEverythingAt(filled *graph.Graph, reading clock.Reading) {
	filled.Observed = clock.Observed{
		LastDataAt: telemetrytest.Epoch(),
		LowestAt:   telemetrytest.Epoch(),
		Elapsed:    time.Duration(reading) * time.Second,
		Pauses: clock.Pauses{
			ResumedAt:    reading,
			PreviousAt:   reading,
			StoppedAt:    reading,
			VisibleChain: reading,
		},
	}
	for index := range filled.Evidence {
		filled.Evidence[index] = graph.Evidence{
			HeardAt:         reading,
			FailedAt:        reading,
			CallUnknownAt:   reading,
			CallerUnknownAt: reading,
			EvictedAt:       reading,
			LastDataAtUnix:  math.MaxUint32,
		}
	}
	for _, edge := range filled.Edges {
		edge.CalledAt = reading
	}
}

func countToTheLargest(filled *graph.Graph) {
	for _, node := range filled.Nodes {
		node.UnansweredCalls, node.UnansweredFailedCalls, node.Served = math.MaxUint64, math.MaxUint64, math.MaxUint64
	}
	for _, edge := range filled.Edges {
		edge.Calls, edge.FailedCalls = math.MaxUint64, math.MaxUint64
	}
}

func TestAFilledCheckpointFitsTheWorstImageOfItsLimits(t *testing.T) {
	tests := []struct {
		name   string
		limits *topology.Limits
		filled func(tb testing.TB, limits *topology.Limits) *topology.Builder
	}{
		{
			name:   "every limit filled",
			limits: filledLimits(),
			filled: filledTB,
		},
		{
			name:   "the smallest matcher",
			limits: matcherLimits(fewestPending, fewestTombstones),
			filled: filledTB,
		},
		{
			name:   "skewed toward pending",
			limits: skewedTowardPending(),
			filled: filledTB,
		},
		{
			name:   "skewed toward tombstones",
			limits: matcherLimits(fewPending, skewedTombstones),
			filled: filledTB,
		},
		{
			name:   "cmd default ratio 1:10",
			limits: matcherLimits(defaultRatioPending, defaultRatioPending*defaultRatioOneTo),
			filled: filledTB,
		},
		{
			name:   "a graph of 1000 nodes and 5000 edges",
			limits: graphLimits(1_000, 5_000),
			filled: worstGraphTB,
		},
		{
			name:   "a graph of 10000 nodes and 7500 edges",
			limits: graphLimits(10_000, 7_500),
			filled: worstGraphTB,
		},
		{
			name:   "a graph of 1000 nodes and 500000 edges",
			limits: graphLimits(1_000, 500_000),
			filled: worstGraphTB,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			image := writeTB(t, tt.filled(t, tt.limits))

			assertSectionsFit(t, sectionBytes(image), tt.limits.WorstSectionBytes())
			if worst := tt.limits.WorstCheckpointBytes(); int64(len(image)) > worst {
				t.Errorf("image of %d bytes is over the worst image %d of its limits", len(image), worst)
			}
		})
	}
}

func assertSectionsFit(t *testing.T, written, worst map[checkpoint.Tag]int64) {
	t.Helper()
	for _, tag := range []checkpoint.Tag{topology.SectionMatcher, topology.SectionGraph, topology.SectionTraffic} {
		if written[tag] > worst[tag] {
			t.Errorf("section %d of %d bytes is over its share %d of the worst image", tag, written[tag], worst[tag])
		}
	}
}

func TestEachMatcherPartPaysForItsOwnEntries(t *testing.T) {
	tests := []struct {
		name   string
		raised *topology.Limits
	}{
		{
			name:   "pending halves",
			raised: matcherLimits(fewPending+addedEntries, fewestTombstones),
		},
		{
			name:   "tombstones",
			raised: matcherLimits(fewPending, fewestTombstones+addedEntries),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := matcherLimits(fewPending, fewestTombstones)

			written := matcherSectionBytes(t, tt.raised) - matcherSectionBytes(t, base)
			share := tt.raised.WorstSectionBytes()[topology.SectionMatcher] -
				base.WorstSectionBytes()[topology.SectionMatcher]

			if written > share {
				t.Errorf("%d more %s write %d bytes, over their share %d", addedEntries, tt.name, written, share)
			}
		})
	}
}

func matcherSectionBytes(t *testing.T, limits *topology.Limits) int64 {
	t.Helper()
	return sectionBytes(writeTB(t, filledTB(t, limits)))[topology.SectionMatcher]
}

func TestTheSettingsNamedForTheMemoryAreTheOnesThatSizeTheWorstImage(t *testing.T) {
	named := map[string]fielderr.Name{
		"MaxNodes":                traffic.FieldMaxNodes,
		"MaxEdges":                traffic.FieldMaxEdges,
		"MaxPending":              matcher.FieldMaxPending,
		"MaxTombstones":           tombstone.FieldMaxTombstones,
		"MaxSeries":               traffic.FieldMaxSeries,
		"SketchEntries":           sketch.FieldMaxEntries,
		"Windows.Delay":           stream.FieldDelay,
		"Windows.AllowedLateness": stream.FieldAllowedLateness,
		"Windows.SlackWindows":    stream.FieldSlackWindows,
		"Windows.Size":            stream.FieldSize,
	}
	before := builderLimits().WorstCheckpointBytes()
	var grow, shrink []fielderr.Name
	for path, index := range settingsOf(reflect.TypeFor[topology.Limits]()) {
		doubled := builderLimits()
		value := reflect.ValueOf(doubled).Elem().FieldByIndex(index)
		value.SetInt(value.Int() * 2)
		name, known := named[path]
		if !known {
			name = fielderr.Name(path)
		}
		after := doubled.WorstCheckpointBytes()
		if after > before {
			grow = append(grow, name)
		}
		if after < before {
			shrink = append(shrink, name)
		}
	}

	lower, raise := topology.HeapFields()

	difftest.Assert(t, "settings to lower", slices.Sorted(slices.Values(grow)), slices.Sorted(slices.Values(lower)))
	difftest.Assert(t, "settings to raise", shrink, raise)
}

func settingsOf(owner reflect.Type) map[string][]int {
	settings := map[string][]int{}
	for i := range owner.NumField() {
		field := owner.Field(i)
		if field.Type.Kind() != reflect.Struct {
			settings[field.Name] = []int{i}
			continue
		}
		for name, inner := range settingsOf(field.Type) {
			settings[field.Name+"."+name] = append([]int{i}, inner...)
		}
	}
	return settings
}
