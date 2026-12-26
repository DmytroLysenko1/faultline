package natsunit

import (
	"context"
	"log/slog"
	"slices"
	"strconv"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

const beyondBounds = "+Inf"

func (u *Journals) statsGroups(context.Context) []slog.Attr {
	stats := u.journal.Stats()
	return []slog.Attr{
		{
			Key:   layerJournal,
			Value: slog.GroupValue(slices.Concat(journalAttrs(&stats), p99Attrs(new(u.takeInterval(&stats.PubAck))))...),
		},
	}
}

func (u *Journals) takeInterval(counted *journal.Histogram) journal.Histogram {
	interval := counted.Since(&u.reported)
	u.reported = *counted
	return interval
}

func journalAttrs(stats *journal.Stats) []slog.Attr {
	return []slog.Attr{
		slog.Uint64("published", stats.Published),
		slog.Uint64("duplicates", stats.Duplicates),
		{
			Key:   "failed",
			Value: failedValue(&stats.Failed),
		},
		slog.Uint64("encode_too_large", stats.EncodeTooLarge),
		slog.Uint64("doomed", stats.Doomed),
		slog.Uint64("closing", stats.Closing),
		slog.Uint64("interrupted", stats.Interrupted),
		{
			Key:   "puback_le_ms",
			Value: latencyValue(&stats.PubAck),
		},
		{
			Key:   "append_le_ms",
			Value: latencyValue(&stats.Append),
		},
	}
}

func failedValue(failed *[natsjs.ReasonCount]uint64) slog.Value {
	attrs := make([]slog.Attr, 0, len(failed))
	for reason, count := range failed {
		attrs = append(attrs, slog.Uint64(natsjs.Reason(reason).String(), count))
	}
	return slog.GroupValue(attrs...)
}

func latencyValue(histogram *journal.Histogram) slog.Value {
	bounds := journal.LatencyBounds()
	cumulative := histogram.Cumulative()
	attrs := make([]slog.Attr, 0, len(cumulative))
	for bucket, bound := range bounds {
		attrs = append(attrs, slog.Uint64(strconv.Itoa(int(bound.Milliseconds())), cumulative[bucket]))
	}
	return slog.GroupValue(append(attrs, slog.Uint64(beyondBounds, cumulative[len(bounds)]))...)
}

func p99Attrs(interval *journal.Histogram) []slog.Attr {
	p99, acknowledged := interval.P99()
	if !acknowledged {
		return nil
	}
	name := "puback_p99_ms"
	if p99.Over {
		name = "puback_p99_over_ms"
	}
	return []slog.Attr{
		slog.Int64(name, p99.Bound.Milliseconds()),
	}
}
