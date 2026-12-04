package processing

import (
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

func StatsGroups(snapshot *topology.Snapshot, timings Timings, now time.Time) []slog.Attr {
	return append(snapshot.StatsAttrs(now), slog.Attr{
		Key:   "pipeline",
		Value: timings.LogValue(),
	})
}

func (t Timings) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int64("iteration_max_us", t.Iteration.Microseconds()),
		slog.Int64("apply_max_us", t.Apply.Microseconds()),
		slog.Int64("fire_max_us", t.Fire.Microseconds()),
		slog.Int64("publish_max_us", t.Publish.Microseconds()),
	)
}
