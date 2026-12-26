package partition

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	maxPendingCalls = 100_000
	maxTombstones   = 100
)

func restoredLife(t *testing.T, builder *topology.Builder) *unit {
	t.Helper()
	builder.Fire()
	life := &unit{
		graph: &memgraph.Store{},
		resumed: processing.Resumed{
			Builder: builder,
		},
	}
	if err := life.publishGraph(t.Context()); err != nil {
		t.Fatalf("publish the restored graph: %v", err)
	}
	return life
}

func fewTombstones(t *testing.T) *topology.Builder {
	t.Helper()
	limits := processingtest.Limits()
	limits.MaxPending, limits.MaxTombstones = maxPendingCalls, maxTombstones
	builder, err := topology.NewBuilder(&limits, telemetrytest.Epoch())
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	return builder
}

func applyCalls(t *testing.T, builder *topology.Builder, firstTrace uint64, count int, end time.Time) {
	t.Helper()
	builder.Apply(new(processingtest.TimedCalls(t, firstTrace, count, "a", "b", end)))
}

func TestTheFirstReportOfARestoredLifeStartsFromItsTotals(t *testing.T) {
	now := telemetrytest.Epoch().Add(24 * time.Hour)
	judged := []string{selfalert.LateDropRatioHigh, selfalert.TombstonesEvicting}
	tests := []struct {
		name    string
		past    func(t *testing.T, builder *topology.Builder)
		present func(t *testing.T, builder *topology.Builder)
		want    map[string]string
	}{
		{
			name: "evictions and late calls of the past life",
			past: func(t *testing.T, builder *topology.Builder) {
				t.Helper()
				applyCalls(t, builder, 1, 2000, now)
				applyCalls(t, builder, 10_000, 100, telemetrytest.Epoch())
			},
			present: func(*testing.T, *topology.Builder) {},
			want: map[string]string{
				selfalert.LateDropRatioHigh:  "unknown",
				selfalert.TombstonesEvicting: "ok",
			},
		},
		{
			name: "a clean past and evictions and late calls of this life",
			past: func(*testing.T, *topology.Builder) {},
			present: func(t *testing.T, builder *topology.Builder) {
				t.Helper()
				applyCalls(t, builder, 1, 2000, now)
				applyCalls(t, builder, 10_000, 100, telemetrytest.Epoch())
			},
			want: map[string]string{
				selfalert.LateDropRatioHigh:  "raised",
				selfalert.TombstonesEvicting: "raised",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := fewTombstones(t)
			tt.past(t, builder)
			life := restoredLife(t, builder)
			tt.present(t, builder)
			builder.Fire()
			if err := life.graph.Publish(t.Context(), builder.Snapshot()); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			evaluator := selfalert.NewEvaluator(selfalert.GraphRules(time.Hour))
			sample := &selfalert.Sample{
				Now: now,
			}

			life.sampleGraph(t.Context(), sample)
			evaluator.Evaluate(sample)

			difftest.Assert(t, "states", tt.want, rolestacktest.AlertStates(t, evaluator, judged...))
		})
	}
}
