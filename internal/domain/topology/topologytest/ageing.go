package topologytest

import (
	"bytes"
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
)

const BatchEvery = 30 * time.Second

type Ageing struct {
	Limits  topology.Limits
	Builder *topology.Builder
	Now     time.Time
	tb      testing.TB
	trace   uint64
}

func NewAgeing(tb testing.TB, limits topology.Limits) *Ageing {
	tb.Helper()
	builder, err := topology.NewBuilder(&limits, telemetrytest.Epoch())
	if err != nil {
		tb.Fatalf("NewBuilder: %v", err)
	}
	return &Ageing{
		Limits:  limits,
		Builder: builder,
		Now:     telemetrytest.Epoch(),
		tb:      tb,
	}
}

func (a *Ageing) NextTrace() uint64 {
	a.trace++
	return a.trace
}

func (a *Ageing) Pair(caller, callee string) []span.Span {
	a.tb.Helper()
	return TimedPair(a.tb, a.NextTrace(), caller, callee, a.Now, false)
}

func (a *Ageing) Half(spanKind kind.Kind, service string) span.Span {
	a.tb.Helper()
	return TimedHalf(a.tb, spanKind, a.NextTrace(), service, a.Now, false)
}

func (a *Ageing) Unanswered(service string) span.Span {
	a.tb.Helper()
	return a.Half(kind.Client, service)
}

func (a *Ageing) Failed(service string) span.Span {
	a.tb.Helper()
	return TimedHalf(a.tb, kind.Client, a.NextTrace(), service, a.Now, true)
}

func (a *Ageing) Heard(services ...string) []span.Span {
	a.tb.Helper()
	return lo.Map(services, func(service string, _ int) span.Span {
		return a.Half(kind.Internal, service)
	})
}

func (a *Ageing) Batch(spans ...span.Span) *batch.Batch {
	a.tb.Helper()
	received, err := batch.New(spans, a.Now)
	if err != nil {
		a.tb.Fatalf("batch.New: %v", err)
	}
	return &received
}

func (a *Ageing) Receive(spans ...span.Span) {
	a.tb.Helper()
	a.Builder.Apply(a.Batch(spans...))
}

func (a *Ageing) After(gap time.Duration, spans func() []span.Span) {
	a.tb.Helper()
	a.Now = a.Now.Add(gap)
	a.Receive(spans()...)
}

func (a *Ageing) During(length time.Duration, spans func() []span.Span) {
	a.tb.Helper()
	a.DuringEvery(BatchEvery, length, spans)
}

func (a *Ageing) DuringEvery(every, length time.Duration, spans func() []span.Span) {
	a.tb.Helper()
	for end := a.Now.Add(length); a.Now.Before(end); {
		a.After(every, spans)
	}
}

func (a *Ageing) Restart() {
	a.tb.Helper()
	var image bytes.Buffer
	if err := a.Builder.WriteCheckpoint(&image); err != nil {
		a.tb.Fatalf("WriteCheckpoint: %v", err)
	}
	builder, err := topology.RestoreBuilder(&a.Limits, &image)
	if err != nil {
		a.tb.Fatalf("RestoreBuilder: %v", err)
	}
	builder.Continue(a.Builder.Continuity())
	a.Builder = builder
}

func (a *Ageing) Node(service string) topology.NodeView {
	a.tb.Helper()
	node, found := lo.Find(a.Builder.Snapshot().Nodes, func(node topology.NodeView) bool {
		return node.Service == telemetrytest.Service(service)
	})
	if !found {
		a.tb.Fatalf("node %s is not in the snapshot", service)
	}
	return node
}

func (a *Ageing) Edge(caller, callee string) topology.EdgeView {
	a.tb.Helper()
	source := graph.ServiceNodeID(telemetrytest.Service(caller))
	target := graph.ServiceNodeID(telemetrytest.Service(callee))
	edge, found := lo.Find(a.Builder.Snapshot().Edges, func(edge topology.EdgeView) bool {
		return edge.Source == source && edge.Target == target
	})
	if !found {
		a.tb.Fatalf("edge %s → %s is not in the snapshot", caller, callee)
	}
	return edge
}

func (a *Ageing) WantStatus(moment, caller, callee string, want graph.Status) {
	a.tb.Helper()
	if got := a.Edge(caller, callee).Status; got != want {
		a.tb.Errorf("%s: %s → %s has status %d, want %d", moment, caller, callee, got, want)
	}
	a.Restart()
	if got := a.Edge(caller, callee).Status; got != want {
		a.tb.Errorf("%s, restarted: %s → %s has status %d, want %d", moment, caller, callee, got, want)
	}
}
