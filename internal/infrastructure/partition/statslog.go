package partition

import (
	"log/slog"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func statsAttrs(snapshot *topology.Snapshot, maxPending int, timings processing.Timings, now time.Time) []slog.Attr {
	return []slog.Attr{
		slog.Uint64("revision", snapshot.Revision),
		slog.Int("nodes", len(snapshot.Nodes)),
		slog.Int("edges", len(snapshot.Edges)),
		{
			Key:   "pairing",
			Value: pairingValue(&snapshot.PairingStats, maxPending),
		},
		{
			Key:   "graph",
			Value: graphValue(snapshot),
		},
		{
			Key:   "windows",
			Value: windowsValue(snapshot, now),
		},
		{
			Key:   "cardinality",
			Value: cardinalityValue(&snapshot.TrafficStats),
		},
		{
			Key:   "sketch",
			Value: sketchValue(&snapshot.TrafficStats),
		},
		{
			Key:   "pipeline",
			Value: timingsValue(timings),
		},
	}
}

func graphValue(snapshot *topology.Snapshot) slog.Value {
	statuses := snapshot.EdgeStatuses()
	return slog.GroupValue(
		slog.Uint64("graph_overflow", snapshot.GraphStats.GraphOverflow),
		slog.Uint64("unanswered_overflow", snapshot.GraphStats.UnansweredOverflow),
		slog.Uint64("node_overflow", snapshot.GraphStats.NodeOverflow),
		slog.Uint64("calls_total", snapshot.CallsTotal()),
		slog.Uint64("served_total", snapshot.ServedTotal()),
		slog.Int("edges_active", statuses.Active),
		slog.Int("edges_inactive", statuses.Inactive),
		slog.Int("edges_unconfirmed", statuses.Unconfirmed),
		slog.Int("edges_hidden", statuses.Hidden),
		slog.Int("edges_unknown", statuses.Unknown),
	)
}

func windowsValue(snapshot *topology.Snapshot, now time.Time) slog.Value {
	stats := &snapshot.TrafficStats
	counters := []slog.Attr{
		slog.Float64("window_size_seconds", snapshot.WindowSize.Seconds()),
		slog.Bool("watermark_known", snapshot.WatermarkKnown),
		slog.Uint64("heartbeats", stats.Heartbeats),
		slog.Uint64("finals", stats.Finals),
		slog.Uint64("untimed", stats.Untimed),
		slog.Uint64("latency_unknown", stats.LatencyUnknown),
		{
			Key:   "subjects",
			Value: engineValue(&stats.Subjects),
		},
		{
			Key:   "operations",
			Value: engineValue(&stats.Operations),
		},
		{
			Key:   "overflow",
			Value: engineValue(&stats.Overflow),
		},
	}
	return slog.GroupValue(slices.Concat(counters, watermarkAttrs(snapshot, now))...)
}

func watermarkAttrs(snapshot *topology.Snapshot, now time.Time) []slog.Attr {
	if !snapshot.WatermarkKnown {
		return nil
	}
	return []slog.Attr{
		slog.String("watermark", snapshot.Watermark.UTC().Format(time.RFC3339Nano)),
		slog.Float64("watermark_lag_seconds", now.Sub(snapshot.Watermark).Seconds()),
	}
}

func pairingValue(stats *matcher.Stats, maxPending int) slog.Value {
	return slog.GroupValue(
		slog.Uint64("observed", stats.Observed),
		slog.Uint64("matched", stats.Matched),
		slog.Uint64("duplicate", stats.Duplicate),
		slog.Uint64("unpairable", stats.Unpairable),
		slog.Uint64("evicted", stats.Evicted),
		slog.Uint64("expired", stats.Expired),
		slog.Uint64("pending", stats.Pending),
		slog.Int("max_pending", maxPending),
		slog.Uint64("expired_caller", stats.ExpiredCaller),
		slog.Uint64("evicted_caller", stats.EvictedCaller),
		slog.Uint64("tombstone_evicted", stats.TombstoneEvicted),
	)
}

func cardinalityValue(stats *traffic.Stats) slog.Value {
	return slog.GroupValue(
		slog.Int("operations", stats.Cardinality.Operations),
		slog.Int("operation_series", stats.Operations.Series),
		slog.Int("overflow_series", stats.Overflow.Series),
		slog.Int("services_over_limit", stats.Cardinality.OwnersOverLimit),
		slog.Bool("series_limit_reached", stats.SeriesLimitReached),
	)
}

func sketchValue(stats *traffic.Stats) slog.Value {
	return slog.GroupValue(
		slog.Int("entries_in_use", stats.Sketch.InUse),
		slog.Int("budget", stats.Sketch.Budget),
		slog.Uint64("collapsed_adds", stats.Sketch.CollapsedAdds),
		slog.Uint64("collapsed_sketches", stats.Sketch.CollapsedSketches),
		slog.Uint64("dropped_samples", stats.Sketch.DroppedSamples),
	)
}

func engineValue(stats *stream.Stats) slog.Value {
	return slog.GroupValue(
		slog.Int("series", stats.Series),
		slog.Int("capacity", stats.Capacity),
		slog.Uint64("offered", stats.Offered),
		slog.Uint64("on_time", stats.OnTime),
		slog.Uint64("late_accepted", stats.LateAccepted),
		slog.Uint64("late_dropped", stats.LateDropped),
		slog.Uint64("no_watermark", stats.NoWatermark),
		slog.Uint64("clock_skew_reassigned", stats.Reassigned),
		slog.Uint64("panes_early", stats.PanesEarly),
		slog.Uint64("panes_on_time", stats.PanesOnTime),
		slog.Uint64("panes_late", stats.PanesLate),
		slog.Uint64("retired", stats.Retired),
	)
}

func timingsValue(timings processing.Timings) slog.Value {
	return slog.GroupValue(
		slog.Int64("iteration_max_us", timings.Iteration.Microseconds()),
		slog.Int64("apply_max_us", timings.Apply.Microseconds()),
		slog.Int64("fire_max_us", timings.Fire.Microseconds()),
		slog.Int64("publish_max_us", timings.Publish.Microseconds()),
	)
}
