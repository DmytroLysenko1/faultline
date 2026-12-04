package topology

import (
	"log/slog"
	"slices"
	"time"
)

func (s *Snapshot) StatsAttrs(now time.Time) []slog.Attr {
	return []slog.Attr{
		slog.Uint64("revision", s.Revision),
		slog.Int("nodes", len(s.Nodes)),
		slog.Int("edges", len(s.Edges)),
		{
			Key:   "pairing",
			Value: s.PairingStats.LogValue(),
		},
		{
			Key:   "graph",
			Value: s.graphValue(),
		},
		{
			Key:   "windows",
			Value: s.windowsValue(now),
		},
		{
			Key:   "cardinality",
			Value: s.TrafficStats.CardinalityValue(),
		},
		{
			Key:   "sketch",
			Value: s.TrafficStats.SketchValue(),
		},
	}
}

func (s *Snapshot) CallsTotal() uint64 {
	var total uint64
	for index := range s.Edges {
		total += s.Edges[index].Calls
	}
	return total
}

func (s *Snapshot) ServedTotal() uint64 {
	var total uint64
	for index := range s.Nodes {
		total += s.Nodes[index].Served
	}
	return total
}

func (s *Snapshot) graphValue() slog.Value {
	return slog.GroupValue(
		slog.Uint64("graph_overflow", s.GraphStats.GraphOverflow),
		slog.Uint64("unanswered_overflow", s.GraphStats.UnansweredOverflow),
		slog.Uint64("node_overflow", s.GraphStats.NodeOverflow),
		slog.Uint64("calls_total", s.CallsTotal()),
		slog.Uint64("served_total", s.ServedTotal()),
	)
}

func (s *Snapshot) windowsValue(now time.Time) slog.Value {
	stats := &s.TrafficStats
	counters := []slog.Attr{
		slog.Float64("window_size_seconds", s.WindowSize.Seconds()),
		slog.Bool("watermark_known", s.WatermarkKnown),
		slog.Uint64("heartbeats", stats.Heartbeats),
		slog.Uint64("finals", stats.Finals),
		slog.Uint64("untimed", stats.Untimed),
		slog.Uint64("latency_unknown", stats.LatencyUnknown),
		{
			Key:   "subjects",
			Value: stats.Subjects.LogValue(),
		},
		{
			Key:   "operations",
			Value: stats.Operations.LogValue(),
		},
		{
			Key:   "overflow",
			Value: stats.Overflow.LogValue(),
		},
	}
	return slog.GroupValue(slices.Concat(counters, s.watermarkAttrs(now))...)
}

func (s *Snapshot) watermarkAttrs(now time.Time) []slog.Attr {
	if !s.WatermarkKnown {
		return nil
	}
	return []slog.Attr{
		slog.String("watermark", s.Watermark.UTC().Format(time.RFC3339Nano)),
		slog.Float64("watermark_lag_seconds", now.Sub(s.Watermark).Seconds()),
	}
}
