package partition

import (
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

func feedSample(stats *feed.Stats, lag selfalert.Measure) *selfalert.Feed {
	return &selfalert.Feed{
		Lags: []selfalert.Measure{
			lag,
		},
		GapRecords:      stats.SequenceGapRecords,
		PoisonRecords:   stats.DeadLettered,
		ConflictsUnread: stats.HeartbeatConflictsUnread,
	}
}

func (u *unit) progressGroups(timings *processing.Timings) []slog.Attr {
	read, stored, held := u.feed.Stats(), u.store.Stats(), u.lease.Stats()
	work := u.work()
	now := u.clock.Now()
	return []slog.Attr{
		{
			Key:   "feed",
			Value: feedValue(u.label, &read, work.progress.feedAttrs(now), now),
		},
		{
			Key:   "checkpoint",
			Value: checkpointValue(&stored, work, timings, now),
		},
		{
			Key:   "lease",
			Value: leaseValue(&held),
		},
	}
}

func feedValue(partition string, stats *feed.Stats, progress []slog.Attr, now time.Time) slog.Value {
	counters := []slog.Attr{
		slog.String("partition", partition),
		slog.Uint64("read", stats.Read),
		slog.Uint64("delivered_batches", stats.DeliveredBatches),
		slog.Uint64("heartbeats", stats.Heartbeats),
		slog.Uint64("held", stats.Held),
		slog.Uint64("released", stats.Released),
		slog.Uint64("consumer_resets", stats.ConsumerResets),
		slog.Uint64("identity_check_failures", stats.IdentityCheckFailures),
		slog.Uint64("sequence_gap_records", stats.SequenceGapRecords),
		slog.Uint64("received_at_clamped", stats.ReceivedAtClamped),
		slog.Float64("clock_skew_max_ms", milliseconds(stats.ClockSkewMax)),
		slog.String("stop", stats.Stop.String()),
		slog.Uint64("dead_lettered", stats.DeadLettered),
		slog.Uint64("heartbeats_written", stats.HeartbeatsWritten),
		slog.Uint64("heartbeat_conflicts", stats.HeartbeatConflicts),
		slog.Uint64("heartbeat_conflicts_unread", stats.HeartbeatConflictsUnread),
		slog.Uint64("heartbeat_failures", stats.HeartbeatFailures),
		slog.Uint64("heartbeats_unconditional", stats.HeartbeatsUnconditional),
		slog.Uint64("purged_through", stats.PurgedThrough),
		slog.Uint64("purge_failures", stats.PurgeFailures),
	}
	return slog.GroupValue(slices.Concat(counters, progress, beforeStartAttrs(stats), stalledAttrs(stats, now))...)
}

func beforeStartAttrs(stats *feed.Stats) []slog.Attr {
	if stats.BeforeStartRecords == 0 {
		return nil
	}
	return []slog.Attr{
		slog.Uint64("before_start_records", stats.BeforeStartRecords),
	}
}

func stalledAttrs(stats *feed.Stats, now time.Time) []slog.Attr {
	if stats.DeadLetterStalled.IsZero() {
		return nil
	}
	return []slog.Attr{
		slog.Float64("dead_letter_stalled_seconds", now.Sub(stats.DeadLetterStalled).Seconds()),
		slog.String("dead_letter_last_error", string(stats.DeadLetterLastError)),
	}
}

func checkpointValue(
	stats *checkpoint.Stats,
	work *partitionWork,
	timings *processing.Timings,
	now time.Time,
) slog.Value {
	attrs := []slog.Attr{
		slog.Uint64("epoch", stats.Epoch),
		{
			Key:   "skipped",
			Value: countsValue(stats.Skipped),
		},
		{
			Key:   "spool_failed",
			Value: spoolFailedValue(&work.spooled),
		},
	}
	if !stats.CommittedAt.IsZero() {
		attrs = append(attrs, slog.Float64("committed_age_seconds", now.Sub(stats.CommittedAt).Seconds()))
	}
	if stats.LastBytes > 0 {
		attrs = append(attrs, slog.Int64("bytes", stats.LastBytes), slog.Float64("upload_seconds", stats.LastUpload.Seconds()))
	}
	if timings != nil {
		attrs = append(attrs, slog.Float64("pause_max_ms", milliseconds(timings.Checkpoint)))
	}
	positions := work.checkpointAttrs(now, stats.CommittedThrough)
	return slog.GroupValue(slices.Concat(attrs, positions, failureAttrs(stats))...)
}

func spoolFailedValue(spooled *processing.CheckpointStats) slog.Value {
	attrs := make([]slog.Attr, 0, len(spooled.Failed))
	for step, count := range spooled.Failed {
		attrs = append(attrs, slog.Uint64(processing.CheckpointStep(step).String(), count))
	}
	return slog.GroupValue(attrs...)
}

func failureAttrs(stats *checkpoint.Stats) []slog.Attr {
	var attrs []slog.Attr
	if stats.LastFailure != "" {
		attrs = append(attrs, slog.String("last_failure", stats.LastFailure))
	}
	if stats.LastSweepError != "" {
		attrs = append(attrs, slog.String("last_sweep_error", stats.LastSweepError))
	}
	return attrs
}

func leaseValue(stats *lease.Stats) slog.Value {
	return slog.GroupValue(
		slog.Bool("held", stats.Held),
		slog.Uint64("renew_failures", stats.RenewFailures),
		slog.Float64("renew_age_seconds", stats.RenewAge.Seconds()),
		slog.Uint64("lost_writes", stats.LostWrites),
	)
}

func countsValue(counts map[string]uint64) slog.Value {
	attrs := make([]slog.Attr, 0, len(counts))
	for _, name := range slices.Sorted(maps.Keys(counts)) {
		attrs = append(attrs, slog.Uint64(name, counts[name]))
	}
	return slog.GroupValue(attrs...)
}

func milliseconds(took time.Duration) float64 {
	return float64(took) / float64(time.Millisecond)
}
