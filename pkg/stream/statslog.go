package stream

import "log/slog"

func (s *Stats) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("series", s.Series),
		slog.Int("capacity", s.Capacity),
		slog.Uint64("offered", s.Offered),
		slog.Uint64("on_time", s.OnTime),
		slog.Uint64("late_accepted", s.LateAccepted),
		slog.Uint64("late_dropped", s.LateDropped),
		slog.Uint64("no_watermark", s.NoWatermark),
		slog.Uint64("clock_skew_reassigned", s.Reassigned),
		slog.Uint64("panes_early", s.PanesEarly),
		slog.Uint64("panes_on_time", s.PanesOnTime),
		slog.Uint64("panes_late", s.PanesLate),
		slog.Uint64("retired", s.Retired),
	)
}
