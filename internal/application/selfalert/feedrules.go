package selfalert

import "time"

const (
	lagLimit  = 30 * time.Second
	fillLimit = 0.85
)

func FeedRules() []Rule {
	return []Rule{
		measureRule(FeedLagHigh, feedOf, lagLimit.Seconds(), func(feed *Feed) []Measure {
			return feed.Lags
		}),
		countRule(SequenceGap, clearReports, feedOf, func(feed *Feed) uint64 {
			return feed.GapRecords
		}),
		countRule(PoisonRecords, clearReports, feedOf, func(feed *Feed) uint64 {
			return feed.PoisonRecords
		}),
		countRule(ConflictUnread, clearReports, feedOf, func(feed *Feed) uint64 {
			return feed.ConflictsUnread
		}),
	}
}

func CheckpointRules(stale time.Duration) []Rule {
	return []Rule{
		measureRule(CheckpointStale, checkpointOf, stale.Seconds(), func(checkpoint *Checkpoint) []Measure {
			return checkpoint.Unsecured
		}),
	}
}

func StreamRules() []Rule {
	return []Rule{
		measureRule(StreamNearFull, streamOf, fillLimit, func(stream *Stream) []Measure {
			return stream.Fills
		}),
	}
}

func checkpointOf(sample *Sample) *Checkpoint {
	return sample.Checkpoint
}

func streamOf(sample *Sample) *Stream {
	return sample.Stream
}

func feedOf(sample *Sample) *Feed {
	return sample.Feed
}
