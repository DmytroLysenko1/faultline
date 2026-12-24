package topology

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type Snapshot struct {
	Revision       uint64
	GeneratedAt    time.Time
	Nodes          []NodeView
	Edges          []EdgeView
	WindowSize     time.Duration
	Watermark      time.Time
	LastDataAt     time.Time
	WatermarkKnown bool
	PairingStats   matcher.Stats
	GraphStats     graph.Stats
	TrafficStats   traffic.Stats
}

type published struct {
	revision    uint64
	generatedAt time.Time
	nodes       int
	edges       int
}

func (p published) differsFrom(services *graph.Graph) bool {
	return len(services.Nodes) != p.nodes || len(services.Edges) != p.edges
}

func (p published) next(view *graph.View) published {
	return published{
		revision:    p.revision + 1,
		generatedAt: view.GeneratedAt,
		nodes:       len(view.Nodes),
		edges:       len(view.Edges),
	}
}

func (b *Builder) Snapshot() *Snapshot {
	view, summaries := b.publish()
	taken := &Snapshot{
		Revision:    b.published.revision,
		GeneratedAt: b.published.generatedAt,
		LastDataAt:  b.Graph.Observed.LastDataAt,
	}
	taken.setViews(b.Graph, &view, &summaries)
	taken.setWindows(&summaries)
	taken.setStats(b)
	return taken
}

func (b *Builder) publish() (graph.View, traffic.View) {
	graphChanged, summariesChanged := b.Graph.Dirty, b.Traffic.Changed()
	view, summaries := b.Graph.CurrentView(), b.Traffic.View()
	b.advance(&view, graphChanged, summariesChanged)
	return view, summaries
}

func (s *Snapshot) setViews(services *graph.Graph, view *graph.View, summaries *traffic.View) {
	now := services.Observed.Moment()
	s.Nodes = nodeViews(view.Nodes, services.Evidence, now, summaries.Nodes)
	s.Edges = edgeViews(view.Edges, services.Evidence, now, summaries.Edges)
}

func (s *Snapshot) setWindows(summaries *traffic.View) {
	s.WindowSize = summaries.WindowSize
	s.Watermark, s.WatermarkKnown = summaries.Watermark.Time, summaries.Watermark.Known
}

func (s *Snapshot) setStats(b *Builder) {
	s.PairingStats = b.Matcher.Stats
	s.GraphStats = b.Graph.Stats
	s.TrafficStats = b.Traffic.Stats()
}

func (b *Builder) advance(view *graph.View, graphChanged, summariesChanged bool) {
	if !graphChanged && !summariesChanged {
		return
	}
	b.published = b.published.next(view)
	if summariesChanged {
		b.published.generatedAt = later(view.GeneratedAt, b.Graph.Observed.Arrivals.Now())
	}
}

func later(first, second time.Time) time.Time {
	if second.After(first) {
		return second
	}
	return first
}

func (s *Snapshot) CallsTotal() uint64 {
	var total uint64
	for index := range s.Edges {
		total += s.Edges[index].Calls
	}
	return total
}

func (s *Snapshot) ServedTotal() uint64 {
	var total uint64
	for index := range s.Nodes {
		total += s.Nodes[index].Served
	}
	return total
}

type EdgeStatuses struct {
	Active      int
	Inactive    int
	Unconfirmed int
	Hidden      int
	Unknown     int
}

func (s *Snapshot) EdgeStatuses() EdgeStatuses {
	var edgesWith [math.MaxUint8 + 1]int
	for index := range s.Edges {
		edgesWith[s.Edges[index].Status]++
	}
	return EdgeStatuses{
		Active:      edgesWith[graph.Active],
		Inactive:    edgesWith[graph.Inactive],
		Unconfirmed: edgesWith[graph.Unconfirmed],
		Hidden:      edgesWith[graph.Hidden],
		Unknown:     edgesWith[graph.Unknown],
	}
}
