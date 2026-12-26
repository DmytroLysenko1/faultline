package selfalert

import (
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
	attrs := []slog.Attr{
		slog.Float64(name+suffixAtLeast, m.AtLeast),
	}
	if !m.Known() {
		return attrs
	}
	return append(attrs, slog.Float64(name+suffixAtMost, m.AtMost))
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
	reading := worstOf(measures)
	reading.Threshold = threshold
	for _, measure := range measures {
		switch measure.against(threshold) {
		case verdictHigh:
			reading.Above++
		case verdictNoData:
			reading.Unknown++
		case verdictLow, verdictSteady, verdictInsufficient:
		}
	}
	return reading, reading.verdictOf(len(measures))
}

func worstOf(measures []Measure) Reading {
	var worst Reading
	for index, measure := range measures {
		if index == 0 || measure.AtLeast > worst.Value {
			worst.Value, worst.Partition = measure.AtLeast, measure.Partition
		}
	}
	return worst
}

func (r *Reading) verdictOf(measured int) verdict {
	switch {
	case r.Above > 0:
		return verdictHigh
	case measured == 0 || r.Unknown > 0:
		return verdictNoData
	}
	return verdictLow
}
