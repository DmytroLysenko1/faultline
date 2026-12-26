package selfalert

func FeedRules() []Rule {
	return []Rule{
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

func feedOf(sample *Sample) *Feed {
	return sample.Feed
}
