package traffic

import (
	"fmt"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
)

type edgeEnds struct {
	Caller     resource.ServiceRef
	Callee     resource.ServiceRef
	CalleeNode handle.Node
}

type subjectBook struct {
	nodes []resource.ServiceRef
	edges []edgeEnds
}

func newSubjectBook(maxNodes, maxEdges int) subjectBook {
	return subjectBook{
		nodes: make([]resource.ServiceRef, 0, maxNodes),
		edges: make([]edgeEnds, 0, maxEdges),
	}
}

func (b *subjectBook) noteNode(node handle.Node, service resource.ServiceRef) {
	b.nodes = extended(b.nodes, int(node))
	b.nodes[node] = service
}

func (b *subjectBook) noteCall(edge handle.Edge, callee handle.Node, observed *call.Call) {
	b.noteEdge(edge, edgeEnds{
		Caller:     observed.Caller,
		Callee:     observed.Callee,
		CalleeNode: callee,
	})
	b.noteNode(callee, observed.Callee)
}

func (b *subjectBook) noteEdge(edge handle.Edge, ends edgeEnds) {
	b.edges = extended(b.edges, int(edge))
	b.edges[edge] = ends
}

func (b *subjectBook) names(key subjectKey) bool {
	switch key.Kind {
	case SubjectNode:
		return b.nodes[key.Subject] != resource.ServiceRef{}
	case SubjectEdge:
		return b.edges[key.Subject] != edgeEnds{}
	}
	return false
}

func (b *subjectBook) owner(key operationKey) handle.Node {
	if key.Kind == SubjectNode {
		return handle.Node(key.Subject)
	}
	return b.edges[key.Subject].CalleeNode
}

func (b *subjectBook) services(key subjectKey) (caller, callee resource.ServiceRef) {
	if key.Kind == SubjectNode {
		return resource.ServiceRef{}, b.nodes[key.Subject]
	}
	ends := b.edges[key.Subject]
	return ends.Caller, ends.Callee
}

func extended[T any](items []T, index int) []T {
	if index < len(items) {
		return items
	}
	if index >= cap(items) {
		panic(fmt.Sprintf("traffic: handle %d is past the limit of %d subjects", index, cap(items)))
	}
	return items[:index+1]
}
