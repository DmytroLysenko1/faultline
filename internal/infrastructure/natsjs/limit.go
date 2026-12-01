package natsjs

import (
	"errors"
	"fmt"
	"math"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	fieldUsed = "used"
	unlimited = -1
)

var errBelowWant = errors.New("nats holds less than the topology needs")

func CheckLimit[T ~int64](stream, field string, want, got T) ([]Drift, error) {
	if got == want {
		return nil, nil
	}
	drift := Drift{
		Stream: stream,
		Field:  field,
		Want:   fmt.Sprint(want),
		Got:    fmt.Sprint(got),
	}
	if Bounded(int64(got)) < Bounded(int64(want)) {
		return nil, fmt.Errorf("%w: %s", errBelowWant, drift)
	}
	drift.Ratio = ratio(int64(want), int64(got))
	return []Drift{drift}, nil
}

func UsedAbove(stream string, limit, used int64) []Drift {
	if used <= Bounded(limit) {
		return nil
	}
	return []Drift{{
		Stream: stream,
		Field:  fieldUsed,
		Want:   fmt.Sprint(limit),
		Got:    fmt.Sprint(used),
		Ratio:  ratio(limit, used),
	}}
}

func StoredBytes(info *jetstream.StreamInfo) int64 {
	if info.State.Bytes > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(info.State.Bytes)
}

func Bounded(limit int64) int64 {
	if limit == unlimited {
		return math.MaxInt64
	}
	return limit
}

func ratio(limit, value int64) float64 {
	if limit <= 0 || value == unlimited {
		return 0
	}
	return float64(value) / float64(limit)
}
