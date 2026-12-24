package graph

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const latestUnix = uint64(math.MaxInt64 / time.Second)

func (g *Graph) WriteCheckpoint(w *checkpoint.Writer) {
	g.Stats.write(w)
	g.writeProgress(w)
	g.writeNodes(w)
	g.writeEdges(w)
}

func (s *Stats) write(w *checkpoint.Writer) {
	w.Uint(s.GraphOverflow)
	w.Uint(s.UnansweredOverflow)
	w.Uint(s.NodeOverflow)
}

func (g *Graph) writeProgress(w *checkpoint.Writer) {
	w.Bool(g.Dirty)
	w.Time(g.ChangedAt)
	g.Clock.WriteCheckpoint(w)
	g.Observed.WriteCheckpoint(w)
	w.Uint(g.View.Revision)
	w.Time(g.View.GeneratedAt)
}

func (g *Graph) writeNodes(w *checkpoint.Writer) {
	byHandle := make([]*Node, len(g.Nodes))
	for _, node := range g.Nodes {
		byHandle[node.Handle] = node
	}
	w.Count(len(byHandle))
	for _, node := range byHandle {
		node.writeCheckpoint(w)
		g.Evidence[node.Handle].writeCheckpoint(w)
	}
}

func (g *Graph) writeEdges(w *checkpoint.Writer) {
	byHandle := make([]edgeKey, len(g.Edges))
	for key, edge := range g.Edges {
		byHandle[edge.Handle] = key
	}
	w.Count(len(byHandle))
	for _, key := range byHandle {
		g.Edges[key].writeCheckpoint(w)
	}
}

func Restore(limits Limits, r *checkpoint.Reader) (*Graph, error) {
	restored, err := New(limits, time.Time{})
	if err != nil {
		return nil, err
	}
	restored.Stats = readStats(r)
	restored.readProgress(r)
	byHandle := restored.readNodes(r)
	restored.readEdges(r, byHandle)
	restored.restoreView()
	return restored, nil
}

func readStats(r *checkpoint.Reader) Stats {
	return Stats{
		GraphOverflow:      r.Uint(),
		UnansweredOverflow: r.Uint(),
		NodeOverflow:       r.Uint(),
	}
}

func (g *Graph) readProgress(r *checkpoint.Reader) {
	g.Dirty = r.Bool()
	g.ChangedAt = r.Time()
	g.Clock = clock.Restore(r)
	g.Observed = clock.RestoreObserved(r, &g.Clock)
	g.View.Revision = r.Uint()
	g.View.GeneratedAt = r.Time()
}

func (g *Graph) readNodes(r *checkpoint.Reader) []*Node {
	byHandle := make([]*Node, r.Count(g.Limits.MaxNodes))
	for i := range byHandle {
		service := resource.ReadServiceRef(r)
		if _, repeated := g.Nodes[service]; repeated {
			r.Fail("a service node is repeated")
			return nil
		}
		byHandle[i] = g.enroll(service)
		byHandle[i].readCounters(r)
		g.Evidence[byHandle[i].Handle] = readEvidence(r, g.Observed.Reading())
	}
	return byHandle
}

func (g *Graph) readEdges(r *checkpoint.Reader, byHandle []*Node) {
	count := r.Count(g.Limits.MaxEdges)
	for range count {
		g.readEdge(r, byHandle)
	}
}

func (g *Graph) readEdge(r *checkpoint.Reader, byHandle []*Node) {
	caller, callee, found := readEnds(r, byHandle)
	if !found {
		return
	}
	key := edgeKey{
		Caller: caller.Service,
		Callee: callee.Service,
	}
	if _, repeated := g.Edges[key]; repeated {
		r.Fail("an edge is repeated")
		return
	}
	g.connect(key, caller, callee).readCounters(r, g.Observed.Reading())
}

func readEnds(r *checkpoint.Reader, byHandle []*Node) (caller, callee *Node, found bool) {
	caller, callerFound := nodeAt(r, byHandle)
	callee, calleeFound := nodeAt(r, byHandle)
	return caller, callee, callerFound && calleeFound
}

func (n *Node) writeCheckpoint(w *checkpoint.Writer) {
	n.Service.WriteCheckpoint(w)
	w.Uint(n.UnansweredCalls)
	w.Uint(n.UnansweredFailedCalls)
	w.Uint(n.Served)
}

func (n *Node) readCounters(r *checkpoint.Reader) {
	n.UnansweredCalls = r.Uint()
	n.UnansweredFailedCalls = r.Uint()
	n.Served = r.Uint()
}

func (e *Edge) writeCheckpoint(w *checkpoint.Writer) {
	w.Count(int(e.Caller))
	w.Count(int(e.Callee))
	w.Uint(e.Calls)
	w.Uint(e.FailedCalls)
	e.CalledAt.WriteCheckpoint(w)
}

func (e *Edge) readCounters(r *checkpoint.Reader, latest clock.Reading) {
	e.Calls = r.Uint()
	e.FailedCalls = r.Uint()
	e.CalledAt = clock.ReadReading(r, latest)
}

func (e *Evidence) writeCheckpoint(w *checkpoint.Writer) {
	e.HeardAt.WriteCheckpoint(w)
	e.FailedAt.WriteCheckpoint(w)
	e.CallUnknownAt.WriteCheckpoint(w)
	e.CallerUnknownAt.WriteCheckpoint(w)
	e.EvictedAt.WriteCheckpoint(w)
	w.Uint(uint64(max(e.LastDataAtUnix, 0)))
}

func readEvidence(r *checkpoint.Reader, latest clock.Reading) Evidence {
	read := Evidence{
		HeardAt:         clock.ReadReading(r, latest),
		FailedAt:        clock.ReadReading(r, latest),
		CallUnknownAt:   clock.ReadReading(r, latest),
		CallerUnknownAt: clock.ReadReading(r, latest),
		EvictedAt:       clock.ReadReading(r, latest),
	}
	if r.Version() >= clock.FirstObservedVersion {
		read.LastDataAtUnix = readUnix(r)
	}
	return read
}

func readUnix(r *checkpoint.Reader) int64 {
	seconds := r.Uint()
	if seconds > latestUnix {
		r.Fail("the time of the last data is out of range")
		return 0
	}
	return int64(seconds)
}

func nodeAt(r *checkpoint.Reader, byHandle []*Node) (*Node, bool) {
	index := r.Index(len(byHandle))
	if r.Err() != nil {
		return nil, false
	}
	return byHandle[index], true
}

func (g *Graph) restoreView() {
	if g.Dirty || g.View.Revision == 0 {
		return
	}
	g.View.Nodes = sortedCopies(g.Nodes, CompareNodes)
	g.View.Edges = sortedCopies(g.Edges, CompareEdges)
}
