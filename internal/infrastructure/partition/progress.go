package partition

import (
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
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
		return nil
	}
	if !reading.Created.Equal(u.feed.Created()) {
		return feed.ErrStreamIdentity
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
	return tail.StandingAt(u.resumed.Staked.After.Sequence)
}

func (u *unit) journalProgress() *journalProgress {
	seen := &journalProgress{}
	if last := u.followed.Load(); last != nil {
		seen.followed = *last
	}
	seen.feed = u.feed.Progress()
	return seen
}

func (p *journalProgress) lag(now time.Time) selfalert.Measure {
	if p.standing == nil {
		return selfalert.AtLeast(0)
	}
	return p.standing.Lag(now, p.reading, &p.feed)
}

func (p *journalProgress) unsecured(now time.Time, first processing.FirstUnsecured) selfalert.Measure {
	return unsecuredFor(now, first, p.reading, p.lag(now))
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
		attrs = append(attrs,
			slog.Float64("reading_age_seconds", p.reading.Age(now).Seconds()),
			slog.Uint64("pending_records", p.reading.Pending(p.feed.FinishedThrough)),
		)
	}
	return append(attrs, p.lag(now).Attrs("lag")...)
}

func (p *journalProgress) checkpointAttrs(now time.Time, spooled *processing.CheckpointStats, committed uint64) []slog.Attr {
	return append([]slog.Attr{
		slog.Uint64("applied_through", spooled.AppliedThrough),
		slog.Uint64("committed_through", committed),
	}, p.unsecured(now, spooled.Unsecured).Attrs("unsecured")...)
}

func (u *unit) sampleJournal(sample *selfalert.Sample) {
	progress := u.journalProgress()
	stats, spooled := u.feed.Stats(), u.pipeline.CheckpointStats()
	sample.Feed = feedSample(&stats, progress.lag(sample.Now).Of(u.label))
	sample.Checkpoint = &selfalert.Checkpoint{
		Unsecured: []selfalert.Measure{
			progress.unsecured(sample.Now, spooled.Unsecured).Of(u.label),
		},
	}
}
