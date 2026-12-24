package graph

import "github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"

type Status uint8

const (
	Active Status = iota + 1
	Inactive
	Unconfirmed
	Hidden
	Unknown
)

func (g *Graph) StatusOf(edge *Edge, now clock.Moment) Status {
	return edge.StatusAt(now, &g.Evidence[edge.Caller], &g.Evidence[edge.Callee])
}

func (e *Edge) StatusAt(now clock.Moment, caller, callee *Evidence) Status {
	switch {
	case now.Active(e.CalledAt):
		return Active
	case now.Active(caller.FailedAt):
		return Unconfirmed
	case !now.Visible(max(e.CalledAt, caller.FailedAt, caller.EvictedAt, callee.EvictedAt)):
		return Hidden
	case provenSilent(now, caller, callee):
		return Inactive
	default:
		return Unknown
	}
}

func provenSilent(now clock.Moment, caller, callee *Evidence) bool {
	return caller.present(now.Reading) &&
		callee.present(now.Reading) &&
		now.Settled(max(caller.CallUnknownAt, callee.CallerUnknownAt))
}
