package selfalert

import (
	"slices"
	"time"
)

const (
	ClockSkewRatioHigh      = "windows.clock_skew_ratio_high"
	LateDropRatioHigh       = "windows.late_drop_ratio_high"
	WatermarkLagHigh        = "windows.watermark_lag_high"
	CardinalityLimitReached = "windows.cardinality_limit_reached"
	SeriesLimitReached      = "windows.series_limit_reached"
	SketchBudgetExhausted   = "windows.sketch_budget_exhausted"
	AuthDirectoryStale      = "auth.token_directory_stale"
	AuthSequenceRegressed   = "auth.token_sequence_regressed"
	AuthRevokeBlocked       = "auth.token_revoke_blocked"
	AuthBucketDrift         = "auth.token_bucket_drift"
	AuthEpochChanged        = "auth.token_epoch_changed"
	AuthMassRevoke          = "auth.token_mass_revoke"
	NATSWriteNotDenied      = "nats.write_not_denied"
	NATSWriteProbeStale     = "nats.write_probe_stale"
	NATSStateUnread         = "nats.state_unread"
	FeedLagHigh             = "feed.lag_high"
	SequenceGap             = "journal.sequence_gap"
	PoisonRecords           = "journal.poison_records"
	ConflictUnread          = "journal.heartbeat_conflict_unread"
	StreamNearFull          = "journal.stream_near_full"
	CheckpointStale         = "checkpoint.stale"
	PairingSaturated        = "pairing.saturated"
	TombstonesEvicting      = "pairing.tombstones_evicting"
	GraphLimitReached       = "graph.limit_reached"

	minOffered      = 1_000
	raiseRatio      = 0.01
	clearRatio      = 0.005
	lagRaiseReports = 3
	clearReports    = 2
	countHold       = time.Hour
	oneReport       = 1
	limitReached    = 1
)

type verdict uint8

const (
	verdictSteady verdict = iota
	verdictHigh
	verdictLow
	verdictInsufficient
	verdictNoData
)

func (v verdict) notAbove() bool {
	return v == verdictLow || v == verdictSteady
}

type Reading struct {
	Value     float64
	Threshold float64
	Volume    uint64
	Partition string
	Above     int
	Unknown   int
}

type reader func(previous, current *Sample) (Reading, verdict)

type sourceReader[T any] func(previous, current *T, now time.Time) (Reading, verdict)

func sourced[T any](source func(*Sample) *T, read sourceReader[T]) reader {
	return func(previous, current *Sample) (Reading, verdict) {
		answered := source(current)
		if answered == nil {
			return Reading{}, verdictNoData
		}
		last := source(previous)
		if last == nil {
			last = new(T)
		}
		return read(last, answered, current.Now)
	}
}

type Rule struct {
	event      string
	raiseAfter int
	clearAfter int
	holdFor    time.Duration
	escalates  bool
	listOwners bool
	read       reader
}

func GraphRules(watermarkLag time.Duration) []Rule {
	return slices.Concat(ratioRules(), stateRules(watermarkLag), pairingRules(), limitRules())
}

func graphOf(sample *Sample) *Graph {
	return sample.Graph
}

func ratioRules() []Rule {
	return []Rule{
		{
			event:      ClockSkewRatioHigh,
			raiseAfter: oneReport,
			clearAfter: clearReports,
			read: ratioOf(func(counted *Totals) uint64 {
				return counted.Reassigned
			}),
		},
		{
			event:      LateDropRatioHigh,
			raiseAfter: oneReport,
			clearAfter: clearReports,
			read: ratioOf(func(counted *Totals) uint64 {
				return counted.LateDropped
			}),
		},
	}
}

func stateRules(watermarkLag time.Duration) []Rule {
	return []Rule{
		{
			event:      WatermarkLagHigh,
			raiseAfter: lagRaiseReports,
			clearAfter: clearReports,
			read:       sourced(graphOf, watermarkBehind(watermarkLag)),
		},
		{
			event:      CardinalityLimitReached,
			raiseAfter: oneReport,
			clearAfter: clearReports,
			escalates:  true,
			listOwners: true,
			read:       sourced(graphOf, ownersOverLimit),
		},
		flagRule(SeriesLimitReached, graphOf, func(graph *Graph) bool {
			return graph.SeriesLimitReached
		}),
		countRule(SketchBudgetExhausted, clearReports, graphOf, func(graph *Graph) uint64 {
			return graph.Counted.DroppedSamples + graph.Counted.CollapsedAdds
		}),
	}
}

func pairingRules() []Rule {
	return []Rule{
		countRule(PairingSaturated, clearReports, graphOf, func(graph *Graph) uint64 {
			return graph.Counted.PairingEvicted
		}),
		countRule(TombstonesEvicting, clearReports, graphOf, func(graph *Graph) uint64 {
			return graph.Counted.TombstonesEvicted
		}),
	}
}

func limitRules() []Rule {
	return []Rule{
		countRule(GraphLimitReached, clearReports, graphOf, func(graph *Graph) uint64 {
			return graph.Counted.LeftOutOfGraph
		}),
	}
}

func ratioOf(part func(*Totals) uint64) reader {
	return sourced(graphOf, func(previous, current *Graph, _ time.Time) (Reading, verdict) {
		offered := grown(current.Counted.Offered, previous.Counted.Offered)
		reading := Reading{
			Threshold: raiseRatio,
			Volume:    offered,
		}
		if offered == 0 {
			return reading, verdictInsufficient
		}
		reading.Value = float64(grown(part(&current.Counted), part(&previous.Counted))) / float64(offered)
		if offered < minOffered {
			return reading, verdictInsufficient
		}
		return reading, ratioVerdict(reading.Value)
	})
}

func ratioVerdict(ratio float64) verdict {
	switch {
	case ratio > raiseRatio:
		return verdictHigh
	case ratio < clearRatio:
		return verdictLow
	}
	return verdictSteady
}

func watermarkBehind(limit time.Duration) sourceReader[Graph] {
	return func(_, current *Graph, now time.Time) (Reading, verdict) {
		if !current.WatermarkKnown {
			return Reading{}, verdictNoData
		}
		lag := now.Sub(current.Watermark)
		return Reading{
			Value:     lag.Seconds(),
			Threshold: limit.Seconds(),
		}, highWhen(lag > limit)
	}
}

func ownersOverLimit(_, current *Graph, _ time.Time) (Reading, verdict) {
	return Reading{
		Value: float64(current.OwnersOverLimit),
	}, highWhen(current.OwnersOverLimit > 0)
}

func flagRule[T any](event string, source func(*Sample) *T, flag func(*T) bool) Rule {
	return Rule{
		event:      event,
		raiseAfter: oneReport,
		clearAfter: clearReports,
		read:       flagOf(source, flag),
	}
}

func countRule[T any](event string, clearAfter int, source func(*Sample) *T, count func(*T) uint64) Rule {
	return Rule{
		event:      event,
		raiseAfter: oneReport,
		clearAfter: clearAfter,
		read:       grownOf(source, count),
	}
}

func heldCountRule[T any](event string, hold time.Duration, source func(*Sample) *T, count func(*T) uint64) Rule {
	held := countRule(event, oneReport, source, count)
	held.holdFor = hold
	return held
}

func flagOf[T any](source func(*Sample) *T, flag func(*T) bool) reader {
	return sourced(source, func(_, current *T, _ time.Time) (Reading, verdict) {
		if !flag(current) {
			return Reading{}, verdictLow
		}
		return Reading{
			Value: limitReached,
		}, verdictHigh
	})
}

func grownOf[T any](source func(*Sample) *T, count func(*T) uint64) reader {
	return sourced(source, func(previous, current *T, _ time.Time) (Reading, verdict) {
		increase := grown(count(current), count(previous))
		return Reading{
			Value: float64(increase),
		}, highWhen(increase > 0)
	})
}

func highWhen(high bool) verdict {
	if high {
		return verdictHigh
	}
	return verdictLow
}
