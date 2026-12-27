package selfalert

import "time"

func WriteRules() []Rule {
	return []Rule{
		flagRule(NATSWriteNotDenied, writeRightsOf, func(rights *WriteRights) bool {
			return rights.NotDenied
		}),
		flagRule(NATSWriteProbeStale, writesOf, func(writes *Writes) bool {
			return writes.ProbeStale
		}),
	}
}

func ReadRules(unread time.Duration) []Rule {
	return []Rule{
		measureRule(NATSStateUnread, readsOf, unread.Seconds(), func(reads *Reads) []Measure {
			return reads.Unread
		}),
	}
}

func readsOf(sample *Sample) *Reads {
	return sample.Reads
}

func writeRightsOf(sample *Sample) *WriteRights {
	return sample.WriteRights
}

func writesOf(sample *Sample) *Writes {
	return sample.Writes
}
