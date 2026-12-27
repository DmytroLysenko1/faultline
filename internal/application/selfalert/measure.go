package selfalert

import (
	"cmp"
	"log/slog"
	"math"
	"time"
)

const (
	Unbounded = time.Duration(math.MaxInt64)

	suffixAtLeast = "_at_least_seconds"
	suffixAtMost  = "_at_most_seconds"
)

type Measure struct {
	Partition string
	AtLeast   float64
	AtMost    float64
}

func Exactly(value float64) Measure {
	return Measure{
		AtLeast: value,
		AtMost:  value,
	}
}

func AtLeast(value float64) Measure {
	return Measure{
		AtLeast: value,
		AtMost:  math.Inf(1),
	}
}

func Within(atLeast, atMost time.Duration) Measure {
	if atMost == Unbounded {
		return AtLeast(atLeast.Seconds())
	}
	return Measure{
		AtLeast: atLeast.Seconds(),
		AtMost:  max(atLeast, atMost).Seconds(),
	}
}

func Since(now, at time.Time) time.Duration {
	if at.IsZero() {
		return Unbounded
	}
	return now.Sub(at)
}

func Recent(now, at time.Time, limit time.Duration) bool {
	return Since(now, at) <= limit
}

func (m Measure) Of(partition string) Measure {
	m.Partition = partition
	return m
}

func (m Measure) Known() bool {
	return !math.IsInf(m.AtMost, 1)
}

func (m Measure) Attrs(name string) []slog.Attr {
	atLeast := slog.Float64(name+suffixAtLeast, m.AtLeast)
	if !m.Known() {
		return []slog.Attr{atLeast}
	}
	return []slog.Attr{atLeast, slog.Float64(name+suffixAtMost, m.AtMost)}
}

func (m Measure) against(threshold float64) verdict {
	switch {
	case m.AtLeast > threshold:
		return verdictHigh
	case m.AtMost <= threshold:
		return verdictLow
	}
	return verdictNoData
}

func measureRule[T any](
	event string,
	source func(*Sample) *T,
	threshold float64,
	measures func(*T) []Measure,
) Rule {
	return Rule{
		event:      event,
		raiseAfter: oneReport,
		clearAfter: clearReports,
		read: sourced(source, func(_, current *T, _ time.Time) (Reading, verdict) {
			return judged(measures(current), threshold)
		}),
	}
}

func judged(measures []Measure, threshold float64) (Reading, verdict) {
	above, unknown := 0, 0
	for _, measure := range measures {
		switch measure.against(threshold) {
		case verdictHigh:
			above++
		case verdictNoData:
			unknown++
		case verdictLow, verdictSteady, verdictInsufficient:
		}
	}
	worst := worstOf(measures)
	return Reading{
		Value:     worst.AtLeast,
		Threshold: threshold,
		Partition: worst.Partition,
		Above:     above,
		Unknown:   unknown,
	}, measured(len(measures), above, unknown)
}

func worstOf(measures []Measure) Measure {
	if len(measures) == 0 {
		return Measure{}
	}
	return measures[Worst(measures)]
}

func Worst(measures []Measure) int {
	worst := 0
	for index := range measures {
		if measures[index].worseThan(measures[worst]) {
			worst = index
		}
	}
	return worst
}

func (m Measure) worseThan(other Measure) bool {
	return cmp.Or(cmp.Compare(m.AtLeast, other.AtLeast), cmp.Compare(m.AtMost, other.AtMost)) > 0
}

func measured(partitions, above, unknown int) verdict {
	switch {
	case above > 0:
		return verdictHigh
	case partitions == 0 || unknown > 0:
		return verdictNoData
	}
	return verdictLow
}
