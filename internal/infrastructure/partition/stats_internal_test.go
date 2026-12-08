package partition

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const missingGraph = "no graph"

type droppedSnapshots struct{}

func (droppedSnapshots) Publish(context.Context, *topology.Snapshot) error {
	return nil
}

func statsUnit(logs *logtest.Buffer, wall rolestack.Clock) *unit {
	return newUnit(&Config{
		Options: Options{
			Limits: topologytest.Limits(),
		},
		Clock:  wall,
		Logger: logtest.Logger(logs),
	}, nil, &memgraph.Store{}, nil)
}

func TestAPartitionWithoutAGraphWarnsThatItsStatsFailed(t *testing.T) {
	logs := &logtest.Buffer{}
	empty := statsUnit(logs, clock.System{})

	groups := empty.statsGroups(t.Context())

	difftest.Assert(t, "groups", []slog.Attr(nil), groups)
	failed := logs.All(t, eventStatsFailed)
	difftest.Assert(t, "warnings", 1, len(failed))
	if len(failed) == 1 && !strings.Contains(failed[0]["error"].(string), missingGraph) {
		t.Errorf("pipeline.stats_failed = %v, want the missing graph as its error", failed[0])
	}
}

func TestAStatsLineWithoutAGraphKeepsThePipelineTimingsForTheNextLine(t *testing.T) {
	feed := processingtest.NewIterationFeed([]processing.Delivery{processingtest.NewDelivery(processingtest.Pairs(t, 1, 1))})
	ticking := &clocktest.Ticking{
		At:   telemetrytest.Epoch(),
		Step: time.Millisecond,
	}
	pipeline := processingtest.NewPipeline(t, feed, processingtest.NewBuilder(t), droppedSnapshots{}, ticking)
	if err := pipeline.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	unit := statsUnit(&logtest.Buffer{}, ticking)
	unit.pipeline = pipeline

	difftest.Assert(t, "groups", []slog.Attr(nil), unit.statsGroups(t.Context()))
	if kept := pipeline.TakeTimings(); kept.Iteration <= 0 {
		t.Errorf("timings after a stats line without a graph = %+v, want the iteration kept for the next line", kept)
	}
}
