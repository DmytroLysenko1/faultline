package topologytest

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
)

type ServiceNaming func(index int) resource.ServiceRef

func worstSummary(kind red.PaneKind) red.WindowStats {
	return red.WindowStats{
		StartUnixNano:  math.MaxInt64,
		Kind:           kind,
		Revision:       math.MaxUint32,
		Requests:       math.MaxUint64,
		Failed:         math.MaxUint64,
		LatencySamples: math.MaxUint64,
		P50:            time.Duration(math.MaxInt64),
		P95:            time.Duration(math.MaxInt64),
		P99:            time.Duration(math.MaxInt64),
		Observed:       time.Duration(math.MaxInt64),
	}
}

func withWorstRED(snapshot *topology.Snapshot) *topology.Snapshot {
	for i := range snapshot.Nodes {
		snapshot.Nodes[i].Served = math.MaxUint64
		snapshot.Nodes[i].Live = worstSummary(red.PaneEarly)
		snapshot.Nodes[i].Final = worstSummary(red.PaneOnTime)
	}
	for i := range snapshot.Edges {
		snapshot.Edges[i].Live = worstSummary(red.PaneEarly)
		snapshot.Edges[i].Final = worstSummary(red.PaneOnTime)
	}
	snapshot.WindowSize = time.Duration(math.MaxInt64)
	snapshot.Watermark = time.Unix(0, math.MaxInt64)
	snapshot.WatermarkKnown = true
	return snapshot
}

func WorstSnapshot(naming ServiceNaming, nodeCount, edgeCount int) *topology.Snapshot {
	nodes := worstNodes(naming, nodeCount)
	edges := make([]topology.EdgeView, 0, edgeCount)
	for i := range edgeCount {
		source := i % nodeCount
		target := (source + 1 + i/nodeCount) % nodeCount
		edges = append(edges, topology.EdgeView{
			Source:      nodes[source].ID,
			Target:      nodes[target].ID,
			Calls:       math.MaxUint64,
			FailedCalls: math.MaxUint64,
		})
	}
	return withWorstRED(&topology.Snapshot{
		Revision:    math.MaxUint64,
		GeneratedAt: telemetrytest.Epoch(),
		Nodes:       nodes,
		Edges:       edges,
	})
}

func worstNodes(naming ServiceNaming, count int) []topology.NodeView {
	nodes := make([]topology.NodeView, 0, count)
	for i := range count {
		node := graph.NewNode(naming(i))
		node.UnansweredCalls = math.MaxUint64
		node.UnansweredFailedCalls = math.MaxUint64
		nodes = append(nodes, topology.NodeView{
			Node: node,
		})
	}
	return nodes
}
