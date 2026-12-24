package clock

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const FirstAgeingVersion uint32 = 2

const (
	LatestUnix = math.MaxInt64 / int64(time.Second)

	roomToRun     = 10 * 365 * 24 * time.Hour
	longestRun    = math.MaxInt64 - roomToRun
	longestAgeing = math.MaxUint32*time.Second - roomToRun
)

func HasAgeing(r *checkpoint.Reader) bool {
	return r.Version() >= FirstAgeingVersion
}

func (c *Monotonic) WriteCheckpoint(w *checkpoint.Writer) {
	w.Bool(c.Started)
	w.Time(c.Epoch)
	w.Duration(c.Elapsed)
	w.Time(c.BehindFrom)
}

func Restore(r *checkpoint.Reader) Monotonic {
	restored := Monotonic{
		Started: r.Bool(),
		Epoch:   r.Time(),
		Elapsed: r.Duration(),
	}
	if HasAgeing(r) {
		restored.BehindFrom = r.Time()
	}
	if !restored.valid() {
		r.Fail("clock is not monotonic")
	}
	return restored
}

func (c *Monotonic) valid() bool {
	if !c.Started {
		return *c == Monotonic{}
	}
	return within(c.Elapsed, longestRun) && stampable(c.Now()) &&
		(c.BehindFrom.IsZero() || c.BehindFrom.Before(c.Now().Add(-LongestStep)))
}

func stampable(at time.Time) bool {
	return at.Unix() >= 0 && at.Unix() <= LatestUnix
}

func within(value, limit time.Duration) bool {
	return value >= 0 && value <= limit
}
