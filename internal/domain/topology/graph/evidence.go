package graph

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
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
	if !now.Within(e.HeardAt, clock.LongestStep) {
		e.CallUnknownAt, e.CallerUnknownAt = now, now
	}
	e.HeardAt, e.LastDataAtUnix = now, observed.LastDataAt.Unix()
}

func (e *Evidence) unmatched(side role.Role, failed bool, now clock.Reading) {
	switch {
	case side == role.Callee:
		e.CallerUnknownAt = now
	case failed:
		e.FailedAt = now
	default:
		e.CallUnknownAt = now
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

func (g *Graph) Hear(service resource.ServiceRef) {
	if node, exists := g.Nodes[service]; exists {
		g.Evidence[node.Handle].heard(&g.Observed)
	}
}

func (g *Graph) Lose(lost call.Lost) {
	node, exists := g.Nodes[lost.Service]
	if !exists {
		return
	}
	evidence, now := &g.Evidence[node.Handle], g.Observed.Reading()
	evidence.unmatched(lost.Side, lost.Failed, now)
	if lost.Evicted {
		evidence.EvictedAt = now
	}
}

func (e *Evidence) writeCheckpoint(w *checkpoint.Writer) {
	e.HeardAt.WriteCheckpoint(w)
	e.FailedAt.WriteCheckpoint(w)
	e.CallUnknownAt.WriteCheckpoint(w)
	e.CallerUnknownAt.WriteCheckpoint(w)
	e.EvictedAt.WriteCheckpoint(w)
	w.Uint(uint64(max(e.LastDataAtUnix, 0)))
}
