package graph_test

import (
	"fmt"
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const (
	benchNodes = 10_000
	benchEdges = 50_000
)

func BenchmarkHeapPerGraphEdge(b *testing.B) {
	names := lo.Times(benchNodes, func(i int) string {
		return fmt.Sprintf("service-%05d", i)
	})
	calls := lo.Times(benchEdges, func(i int) call.Call {
		return call.Call{
			Caller: telemetrytest.Service(names[i%benchNodes]),
			Callee: telemetrytest.Service(names[(i/benchNodes+i+1)%benchNodes]),
		}
	})
	change := graph.Change{
		Services: lo.Map(names, func(name string, _ int) resource.ServiceRef {
			return telemetrytest.Service(name)
		}),
		Calls: calls,
	}
	limits := graph.Limits{
		MaxNodes: benchNodes,
		MaxEdges: benchEdges,
	}
	for b.Loop() {
		var edges int
		grown := heaptest.Growth(func() any {
			services, err := graph.New(limits, telemetrytest.Epoch())
			if err != nil {
				b.Fatalf("graph.New: %v", err)
			}
			services.Apply(&change)
			services.CurrentView()
			edges = len(services.Edges)
			return services
		})
		b.ReportMetric(float64(grown)/benchEdges, "B/edge(+nodes+view)")
		b.ReportMetric(float64(edges), "edges")
	}
}
