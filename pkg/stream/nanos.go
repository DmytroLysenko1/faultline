package stream

import (
	"math"
	"time"
)

type nanoRange struct {
	earliest time.Time
	latest   time.Time
}

func int64Nanos() nanoRange {
	return nanoRange{
		earliest: time.Unix(0, math.MinInt64),
		latest:   time.Unix(0, math.MaxInt64),
	}
}

func (n *nanoRange) holds(t time.Time) bool {
	return !t.Before(n.earliest) && !t.After(n.latest)
}

func (n *nanoRange) saturated(t time.Time) int64 {
	switch {
	case t.Before(n.earliest):
		return math.MinInt64
	case t.After(n.latest):
		return math.MaxInt64
	}
	return t.UnixNano()
}
