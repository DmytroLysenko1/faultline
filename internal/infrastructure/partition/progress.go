package partition

import (
	"log/slog"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type followed struct {
	reading  *tail.Reading
	standing *tail.Standing
}

type journalProgress struct {
	followed
	feed tail.Progress
}

func (u *unit) follow(reading *tail.Reading) error {
	if reading.Partition != u.config.Options.Partition {
		return errForeignPartition
	}
	if err := u.feed.SameStream(reading.Created); err != nil {
		return err
	}
	now := &followed{
		reading:  reading,
		standing: u.lastStanding().After(reading, u.feed.Progress().FinishedThrough),
	}
	u.followed.Store(now)
	return now.standing.Doubt
}

func (u *unit) lastStanding() *tail.Standing {
	if before := u.followed.Load(); before != nil {
		return before.standing
	}
	return u.feed.Standing()
}

func (u *unit) journalProgress() *journalProgress {
	seen := &journalProgress{}
	if last := u.followed.Load(); last != nil {
		seen.followed = *last
	}
	seen.feed = u.feed.Progress()
	return seen
}

type partitionWork struct {
	progress *journalProgress
	spooled  processing.CheckpointStats
}

func workSeen(progress func() *journalProgress, spooled func() processing.CheckpointStats) *partitionWork {
	seen := &partitionWork{
		progress: progress(),
	}
	seen.spooled = spooled()
	return seen
}

func (u *unit) work() *partitionWork {
	return workSeen(u.journalProgress, u.pipeline.CheckpointStats)
}

func (w *partitionWork) unsecured(now time.Time) selfalert.Measure {
	return unsecuredFor(now, w.spooled.Unsecured, w.progress.reading, w.progress.lag(now))
}

func (p *journalProgress) lag(now time.Time) selfalert.Measure {
	return p.standing.Lag(now, p.reading, &p.feed)
}

func unsecuredFor(
	now time.Time,
	first processing.FirstUnsecured,
	reading *tail.Reading,
	lag selfalert.Measure,
) selfalert.Measure {
	if first.AppliedAt.IsZero() {
		return selfalert.Measure{
			AtMost: lag.AtMost,
		}
	}
	waited := selfalert.Within(max(now.Sub(first.AppliedAt), 0), reading.RecordAge(now, first.StampedAt))
	waited.AtMost = max(waited.AtMost, lag.AtMost)
	return waited
}

func (p *journalProgress) feedAttrs(now time.Time) []slog.Attr {
	attrs := []slog.Attr{
		slog.Uint64("read_through", p.feed.ReadThrough),
		slog.Uint64("finished_through", p.feed.FinishedThrough),
	}
	if p.reading.Fresh(now) {
		attrs = append(attrs, p.reading.AgeAttr(now), slog.Uint64("pending_records", p.reading.Pending(p.feed.FinishedThrough)))
	}
	return append(attrs, p.lag(now).Attrs("lag")...)
}

func (w *partitionWork) checkpointAttrs(now time.Time, committed uint64) []slog.Attr {
	positions := []slog.Attr{
		slog.Uint64("applied_through", w.spooled.AppliedThrough),
		slog.Uint64("committed_through", committed),
	}
	return slices.Concat(positions, w.unsecured(now).Attrs("unsecured"))
}

func (u *unit) sampleJournal(sample *selfalert.Sample) {
	work, stats := u.work(), u.feed.Stats()
	sample.Feed = feedSample(&stats, work.progress.lag(sample.Now).Of(u.label))
	sample.Checkpoint = &selfalert.Checkpoint{
		Unsecured: []selfalert.Measure{
			work.unsecured(sample.Now).Of(u.label),
		},
	}
}
