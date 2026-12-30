package pipeline_test

import (
	"fmt"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	batchesPerSecond     = "batches/s"
	newServiceTraces     = 1 << 40
	newServiceIterations = 16
)

func iterationAfterPrefill(b *testing.B, first uint64) []processing.Delivery {
	b.Helper()
	iteration := make([]processing.Delivery, 0, processing.MaxBatchesPerIteration)
	for _, created := range processingtest.SinglePairsAfterPrefill(b, first, processing.MaxBatchesPerIteration) {
		iteration = append(iteration, processingtest.NewDelivery(created))
	}
	return iteration
}

func BenchmarkIteration50kEdges(b *testing.B) {
	builder := processingtest.PrefilledBuilder(b)
	store, err := memgraph.New(builder.Snapshot())
	if err != nil {
		b.Fatalf("memgraph.New: %v", err)
	}
	var batches uint64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		feed := processingtest.NewIterationFeed(iterationAfterPrefill(b, batches))
		b.StartTimer()
		pipeline := processingtest.NewPipeline(b, feed, builder, store, clocktest.Fixed{
			At: telemetrytest.Epoch(),
		})
		if err := pipeline.Run(b.Context()); err != nil {
			b.Fatalf("Run: %v", err)
		}
		batches += processing.MaxBatchesPerIteration
	}
	b.ReportMetric(float64(batches)/b.Elapsed().Seconds(), batchesPerSecond)
}

func iterationsWithNewServices(b *testing.B, first uint64) [][]processing.Delivery {
	b.Helper()
	iterations := make([][]processing.Delivery, 0, newServiceIterations)
	for service := first; service < first+newServiceIterations; service++ {
		name := fmt.Sprintf("new-%d", service)
		received := processingtest.TimedCalls(b, newServiceTraces+service, 1, name, name, telemetrytest.Epoch())
		iterations = append(iterations, []processing.Delivery{processingtest.NewDelivery(received)})
	}
	return iterations
}

func BenchmarkNewServiceEachIteration(b *testing.B) {
	builder := processingtest.PrefilledBuilder(b)
	store, err := memgraph.New(builder.Snapshot())
	if err != nil {
		b.Fatalf("memgraph.New: %v", err)
	}
	var services uint64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		feed := processingtest.NewIterationFeed(iterationsWithNewServices(b, services)...)
		b.StartTimer()
		pipeline := processingtest.NewPipeline(b, feed, builder, store, clocktest.Fixed{
			At: telemetrytest.Epoch(),
		})
		if err := pipeline.Run(b.Context()); err != nil {
			b.Fatalf("Run: %v", err)
		}
		services += newServiceIterations
	}
	if left := builder.Snapshot().GraphStats.NodeOverflow; left != 0 {
		b.Fatalf("%d services did not fit the graph: run fewer iterations", left)
	}
}

func BenchmarkApplyFire(b *testing.B) {
	builder := processingtest.PrefilledBuilder(b)
	var first uint64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		received := processingtest.SinglePairsAfterPrefill(b, first, processing.MaxBatchesPerIteration)
		first += processing.MaxBatchesPerIteration
		b.StartTimer()
		for index := range received {
			builder.Apply(&received[index])
		}
		builder.Fire()
	}
}
