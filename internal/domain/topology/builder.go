package topology

import (
	"errors"
	"fmt"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type Limits struct {
	PairingTTL              time.Duration
	MaxPending              int
	TombstoneTTL            time.Duration
	MaxTombstones           int
	MaxNodes                int
	MaxEdges                int
	Windows                 stream.Config
	EarlyFirePeriod         time.Duration
	MaxSeries               int
	MaxOperationsPerService int
	SketchEntries           int
}

type Builder struct {
	limits    Limits
	Matcher   *matcher.Matcher
	Graph     *graph.Graph
	Traffic   *traffic.Traffic
	sink      traffic.FinalSink
	change    graph.Change
	served    []int
	published published
}

func NewBuilder(limits *Limits, startedAt time.Time, options ...Option) (*Builder, error) {
	built := unfilled(limits, options)
	built.published.generatedAt = startedAt
	if err := built.fill(startedAt); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	return built, nil
}

func unfilled(limits *Limits, options []Option) *Builder {
	created := &Builder{
		limits: *limits,
	}
	for _, option := range options {
		option(created)
	}
	return created
}

func (b *Builder) fill(startedAt time.Time) error {
	var err error
	if b.Matcher, err = matcher.New(b.limits.matcherLimits()); err != nil {
		return err
	}
	if b.Graph, err = graph.New(b.limits.graphLimits(), startedAt); err != nil {
		return err
	}
	b.Matcher.Lost = b.Graph.Lose
	b.Traffic, err = traffic.New(b.limits.trafficLimits(), b.sink)
	return err
}

func (l *Limits) Validate() error {
	return errors.Join(l.matcherLimits().Validate(), l.trafficLimits().Validate())
}

func (l *Limits) ValidateServed() error {
	return errors.Join(l.matcherLimits().ValidateServed(), l.trafficLimits().ValidateServed())
}

func (l *Limits) matcherLimits() matcher.Limits {
	return matcher.Limits{
		TTL:           l.PairingTTL,
		MaxPending:    l.MaxPending,
		TombstoneTTL:  l.TombstoneTTL,
		MaxTombstones: l.MaxTombstones,
	}
}

func (l *Limits) graphLimits() graph.Limits {
	return graph.Limits{
		MaxNodes: l.MaxNodes,
		MaxEdges: l.MaxEdges,
	}
}

func (l *Limits) trafficLimits() *traffic.Limits {
	return &traffic.Limits{
		Windows:         l.Windows,
		EarlyFirePeriod: l.EarlyFirePeriod,
		MaxNodes:        l.MaxNodes,
		MaxEdges:        l.MaxEdges,
		MaxSeries:       l.MaxSeries,
		MaxPerService:   l.MaxOperationsPerService,
		SketchEntries:   l.SketchEntries,
	}
}

func (b *Builder) Apply(received *batch.Batch) {
	defer b.releaseChange()
	b.advanceClocks(received)
	b.gatherChange(received)
	b.recordTraffic(received, new(b.Graph.Apply(&b.change)))
}

func (b *Builder) advanceClocks(received *batch.Batch) {
	b.Graph.Begin(received.StampedAt, received.Heartbeat)
	b.Matcher.Begin(received.StampedAt, received.WrittenAt)
}

func (b *Builder) gatherChange(received *batch.Batch) {
	b.resetChange(received.StampedAt)
	for i := range received.Spans {
		b.observe(i, &received.Spans[i], received.StampedAt)
	}
}

func (b *Builder) recordTraffic(received *batch.Batch, applied *graph.Applied) {
	b.Traffic.Begin(received)
	for i, edge := range applied.CallEdges {
		b.Traffic.RecordCall(edge, applied.CallCallees[i], &b.change.Calls[i])
	}
	for i, node := range applied.ServedNodes {
		b.Traffic.RecordServed(node, &received.Spans[b.served[i]])
	}
	b.Traffic.End()
}

func (b *Builder) releaseChange() {
	clear(b.change.Services)
	clear(b.change.Calls)
	clear(b.change.Served)
	b.change.Unanswered = nil
}

func (b *Builder) resetChange(stampedAt time.Time) {
	b.change.Unanswered = b.Matcher.Expire(stampedAt)
	b.change.Services = b.change.Services[:0]
	b.change.Calls = b.change.Calls[:0]
	b.change.Served = b.change.Served[:0]
	b.served = b.served[:0]
}

func (b *Builder) observe(index int, observed *span.Span, stampedAt time.Time) {
	_, side := role.Of(observed)
	b.notice(observed.Service, side)
	matched, outcome := b.Matcher.Match(observed, stampedAt)
	if outcome == matcher.OutcomeMatched {
		b.change.Calls = append(b.change.Calls, matched)
	}
	if outcome.Served(side) {
		b.change.Served = append(b.change.Served, observed.Service)
		b.served = append(b.served, index)
	}
}

func (b *Builder) notice(service resource.ServiceRef, side role.Role) {
	if side.Participates() {
		b.change.Services = append(b.change.Services, service)
		return
	}
	b.Graph.Hear(service)
}

func (b *Builder) Fire() {
	b.Traffic.Fire()
}

func (b *Builder) StructureChanged() bool {
	return len(b.Graph.Nodes) != b.published.nodes ||
		len(b.Graph.Edges) != b.published.edges
}
