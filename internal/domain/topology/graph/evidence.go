package graph

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
)

type Evidence struct {
	HeardAt         clock.Reading
	FailedAt        clock.Reading
	CallUnknownAt   clock.Reading
	CallerUnknownAt clock.Reading
	EvictedAt       clock.Reading
	LastDataAtUnix  int64
}

func (e *Evidence) heard(observed *clock.Observed) {
	now := observed.Reading()
	if !e.present(now) {
		e.CallUnknownAt, e.CallerUnknownAt = now, now
	}
	e.HeardAt, e.LastDataAtUnix = now, observed.LastDataAt.Unix()
}

func (e *Evidence) lost(half call.Lost, now clock.Reading) {
	switch {
	case half.CallerUnknown():
		e.CallerUnknownAt = now
	case half.FailedCall():
		e.FailedAt = now
	default:
		e.CallUnknownAt = now
	}
	if half.Evicted {
		e.EvictedAt = now
	}
}

func (e *Evidence) present(now clock.Reading) bool {
	return now.Within(e.HeardAt, clock.LongestStep)
}

func (e *Evidence) SilentSince(now clock.Moment) time.Time {
	if e.LastDataAtUnix == 0 || now.Reading.Within(e.HeardAt, clock.ActiveFor) {
		return time.Time{}
	}
	return time.Unix(e.LastDataAtUnix, 0).UTC()
}

func (g *Graph) SilentSince(node *Node, now clock.Moment) time.Time {
	return g.Evidence[node.Handle].SilentSince(now)
}

func (g *Graph) Hear(service resource.ServiceRef) (known bool) {
	node, known := g.Nodes[service]
	if known {
		g.Evidence[node.Handle].heard(&g.Observed)
	}
	return known
}

func (g *Graph) Lose(half call.Lost) {
	node, known := g.Nodes[half.Service]
	if known {
		g.Evidence[node.Handle].lost(half, g.Observed.Reading())
	}
	if half.Unanswered() {
		g.countUnanswered(node, half)
	}
}

func (g *Graph) countUnanswered(node *Node, half call.Lost) {
	if node == nil {
		g.Stats.UnansweredOverflow++
		return
	}
	node.RecordUnanswered(half)
	g.markChanged()
}
