package selfalert

func natsRules() []rule {
	return []rule{
		flagRule(NATSWriteNotDenied, func(sample *Sample) bool {
			return sample.WriteNotDenied
		}),
		flagRule(NATSWriteProbeStale, func(sample *Sample) bool {
			return sample.WriteProbeStale
		}),
	}
}
