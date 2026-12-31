package graph

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
)

var ErrInvalidLimits = errors.New("invalid graph limits")

type Limits struct {
	MaxNodes int
	MaxEdges int
}

type edgeKey struct {
	Caller resource.ServiceRef
	Callee resource.ServiceRef
}

type View struct {
	Revision    uint64
	GeneratedAt time.Time
	Nodes       []Node
	Edges       []Edge
}

type Change struct {
	Services []resource.ServiceRef
	Calls    []call.Call
	Served   []resource.ServiceRef
}

func (c *Change) Reset() {
	clear(c.Services)
	clear(c.Calls)
	clear(c.Served)
	c.Services, c.Calls, c.Served = c.Services[:0], c.Calls[:0], c.Served[:0]
}

type Applied struct {
	CallEdges   []handle.Edge
	CallCallees []handle.Node
	ServedNodes []handle.Node
}

type Graph struct {
	Limits    Limits
	Nodes     map[resource.ServiceRef]*Node
	Edges     map[edgeKey]*Edge
	Evidence  []Evidence
	Stats     Stats
	Dirty     bool
	ChangedAt time.Time
	Observed  clock.Observed
	View      View
	nodeOrder []*Node
	edgeOrder []*Edge
	applied   Applied
	nextNode  handle.Node
	nextEdge  handle.Edge
}

func New(limits Limits, startedAt time.Time) (*Graph, error) {
	if err := limits.validate(); err != nil {
		return nil, err
	}
	return &Graph{
		Limits: limits,
		Nodes:  make(map[resource.ServiceRef]*Node),
		Edges:  make(map[edgeKey]*Edge),
		View: View{
			GeneratedAt: startedAt,
		},
	}, nil
}

func (l Limits) validate() error {
	switch {
	case l.MaxNodes <= 0 || l.MaxNodes > math.MaxInt32:
		return fmt.Errorf("%w: max nodes %d must be in 1 … %d", ErrInvalidLimits, l.MaxNodes, math.MaxInt32)
	case l.MaxEdges <= 0 || l.MaxEdges > math.MaxInt32:
		return fmt.Errorf("%w: max edges %d must be in 1 … %d", ErrInvalidLimits, l.MaxEdges, math.MaxInt32)
	}
	return nil
}

func (g *Graph) Begin(stampedAt time.Time, heartbeat bool) {
	if heartbeat {
		g.Observed.Heartbeat(stampedAt)
		return
	}
	g.Observed.Advance(stampedAt)
}

func (g *Graph) Apply(change *Change) Applied {
	g.resetApplied()
	if g.add(change) {
		g.markChanged()
	}
	return g.applied
}

func (g *Graph) add(change *Change) (changed bool) {
	changed = g.addNodes(change.Services)
	changed = g.addCalls(change.Calls) || changed
	return g.addServed(change.Served) || changed
}

func (g *Graph) markChanged() {
	g.Dirty = true
	g.ChangedAt = g.Observed.Arrivals.Now()
}

func (g *Graph) resetApplied() {
	g.applied.CallEdges = g.applied.CallEdges[:0]
	g.applied.CallCallees = g.applied.CallCallees[:0]
	g.applied.ServedNodes = g.applied.ServedNodes[:0]
}

func (g *Graph) CurrentView() View {
	if !g.Dirty {
		return g.View
	}
	g.View = View{
		Revision:    g.View.Revision + 1,
		GeneratedAt: g.ChangedAt,
	}
	g.copyIntoView()
	g.Dirty = false
	return g.View
}

func (g *Graph) copyIntoView() {
	g.nodeOrder = inViewOrder(g.nodeOrder, g.Nodes, CompareNodes)
	g.edgeOrder = inViewOrder(g.edgeOrder, g.Edges, CompareEdges)
	g.View.Nodes = copiesOf(g.nodeOrder)
	g.View.Edges = copiesOf(g.edgeOrder)
}

func (g *Graph) addNodes(services []resource.ServiceRef) (changed bool) {
	for _, service := range services {
		changed = g.addNode(service) || changed
	}
	return changed
}

func (g *Graph) addNode(service resource.ServiceRef) (added bool) {
	if g.Hear(service) {
		return false
	}
	if g.fullAt(g.Limits.MaxNodes) {
		g.Stats.NodeOverflow++
		return false
	}
	created := g.enroll(service)
	g.Evidence[created.Handle].heard(&g.Observed)
	return true
}

func (g *Graph) RefusedNodesAt(limit int) bool {
	return g.Stats.NodeOverflow > 0 && g.fullAt(limit)
}

func (g *Graph) fullAt(limit int) bool {
	return len(g.Nodes) >= limit
}

func (g *Graph) enroll(service resource.ServiceRef) *Node {
	created := new(NewNode(service))
	created.Handle = g.nextNode
	g.nextNode++
	g.Nodes[service] = created
	g.nodeOrder = nil
	g.Evidence = append(g.Evidence, Evidence{})
	return created
}

func (g *Graph) NodesByHandle() []*Node {
	nodes := make([]*Node, len(g.Nodes))
	for _, node := range g.Nodes {
		nodes[node.Handle] = node
	}
	return nodes
}

func (g *Graph) EdgesByHandle() []*Edge {
	edges := make([]*Edge, len(g.Edges))
	for _, edge := range g.Edges {
		edges[edge.Handle] = edge
	}
	return edges
}

func (g *Graph) addCalls(calls []call.Call) (changed bool) {
	for i := range calls {
		edge, callee := g.recordCall(&calls[i])
		g.applied.CallEdges = append(g.applied.CallEdges, edge)
		g.applied.CallCallees = append(g.applied.CallCallees, callee)
		changed = changed || edge != handle.None
	}
	return changed
}

func (g *Graph) recordCall(matched *call.Call) (handle.Edge, handle.Node) {
	edge := g.edgeFor(matched)
	if edge == nil {
		g.Stats.GraphOverflow++
		return handle.None, handle.None
	}
	edge.Record(matched, g.Observed.Reading())
	return edge.Handle, edge.Callee
}

func (g *Graph) addServed(served []resource.ServiceRef) (changed bool) {
	for _, service := range served {
		node, exists := g.Nodes[service]
		if !exists {
			g.applied.ServedNodes = append(g.applied.ServedNodes, handle.None)
			continue
		}
		node.RecordServed()
		g.applied.ServedNodes = append(g.applied.ServedNodes, node.Handle)
		changed = true
	}
	return changed
}

func (g *Graph) edgeFor(matched *call.Call) *Edge {
	key := edgeKey{
		Caller: matched.Caller,
		Callee: matched.Callee,
	}
	if edge, exists := g.Edges[key]; exists {
		return edge
	}
	caller, callee, known := g.endsOf(key)
	if !known || len(g.Edges) >= g.Limits.MaxEdges {
		return nil
	}
	return g.connect(key, caller, callee)
}

func (g *Graph) endsOf(key edgeKey) (caller, callee *Node, known bool) {
	caller, callerExists := g.Nodes[key.Caller]
	callee, calleeExists := g.Nodes[key.Callee]
	return caller, callee, callerExists && calleeExists
}

func (g *Graph) connect(key edgeKey, caller, callee *Node) *Edge {
	edge := &Edge{
		Source: caller.ID,
		Target: callee.ID,
		Caller: caller.Handle,
		Callee: callee.Handle,
		Handle: g.nextEdge,
	}
	g.nextEdge++
	g.Edges[key] = edge
	g.edgeOrder = nil
	return edge
}

func inViewOrder[K comparable, V any](kept []*V, items map[K]*V, compare func(a, b *V) int) []*V {
	if kept != nil {
		return kept
	}
	order := slices.AppendSeq(make([]*V, 0, len(items)), maps.Values(items))
	slices.SortFunc(order, compare)
	return order
}

func copiesOf[V any](order []*V) []V {
	copies := make([]V, len(order))
	for i, item := range order {
		copies[i] = *item
	}
	return copies
}
