package traffic

import "log/slog"

func (s *Stats) CardinalityValue() slog.Value {
	return slog.GroupValue(
		slog.Int("operations", s.Cardinality.Operations),
		slog.Int("operation_series", s.Operations.Series),
		slog.Int("overflow_series", s.Overflow.Series),
		slog.Int("services_over_limit", s.Cardinality.OwnersOverLimit),
		slog.Bool("series_limit_reached", s.SeriesLimitReached),
	)
}

func (s *Stats) SketchValue() slog.Value {
	return slog.GroupValue(
		slog.Int("entries_in_use", s.Sketch.InUse),
		slog.Int("budget", s.Sketch.Budget),
		slog.Uint64("collapsed_adds", s.Sketch.CollapsedAdds),
		slog.Uint64("collapsed_sketches", s.Sketch.CollapsedSketches),
		slog.Uint64("dropped_samples", s.Sketch.DroppedSamples),
	)
}
