package matcher

import "log/slog"

func (s *Stats) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Uint64("observed", s.Observed),
		slog.Uint64("matched", s.Matched),
		slog.Uint64("duplicate", s.Duplicate),
		slog.Uint64("unpairable", s.Unpairable),
		slog.Uint64("evicted", s.Evicted),
		slog.Uint64("expired", s.Expired),
		slog.Uint64("pending", s.Pending),
		slog.Uint64("expired_caller", s.ExpiredCaller),
		slog.Uint64("evicted_caller", s.EvictedCaller),
		slog.Uint64("tombstone_evicted", s.TombstoneEvicted),
	)
}
