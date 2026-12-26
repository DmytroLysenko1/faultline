package selfalert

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

func writeRightsOf(sample *Sample) *WriteRights {
	return sample.WriteRights
}

func writesOf(sample *Sample) *Writes {
	return sample.Writes
}
