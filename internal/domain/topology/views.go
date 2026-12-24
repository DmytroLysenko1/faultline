package topology

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type NodeView struct {
	graph.Node
	SilentSince time.Time
	Live        red.WindowStats
	Final       red.WindowStats
}

type EdgeView struct {
	Source      string
	Target      string
	Calls       uint64
	FailedCalls uint64
	Status      graph.Status
	Live        red.WindowStats
	Final       red.WindowStats
}

func nodeViews(
	nodes []graph.Node,
	evidence []graph.Evidence,
	now clock.Moment,
	summaries []traffic.SubjectRED,
) []NodeView {
	views := make([]NodeView, len(nodes))
	for i := range nodes {
		summary := summaryOf(summaries, int(nodes[i].Handle))
		views[i] = NodeView{
			Node:        nodes[i],
			SilentSince: evidence[nodes[i].Handle].SilentSince(now),
			Live:        summary.Live,
			Final:       summary.Final,
		}
	}
	return views
}

func edgeViews(
	edges []graph.Edge,
	evidence []graph.Evidence,
	now clock.Moment,
	summaries []traffic.SubjectRED,
) []EdgeView {
	views := make([]EdgeView, len(edges))
	for i := range edges {
		edge := &edges[i]
		summary := summaryOf(summaries, int(edge.Handle))
		views[i] = EdgeView{
			Source:      edge.Source,
			Target:      edge.Target,
			Calls:       edge.Calls,
			FailedCalls: edge.FailedCalls,
			Status:      edge.StatusAt(now, &evidence[edge.Caller], &evidence[edge.Callee]),
			Live:        summary.Live,
			Final:       summary.Final,
		}
	}
	return views
}

func summaryOf(summaries []traffic.SubjectRED, handle int) traffic.SubjectRED {
	if handle >= len(summaries) {
		return traffic.SubjectRED{}
	}
	return summaries[handle]
}
