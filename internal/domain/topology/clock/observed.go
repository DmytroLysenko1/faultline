package clock

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	LongestStep    = 35 * time.Second
	longestElapsed = math.MaxUint32 * time.Second
)

type Observed struct {
	LastDataAt time.Time
	LowestAt   time.Time
	SeenAt     time.Duration
	Elapsed    time.Duration
	Pauses     Pauses
}

func (c *Observed) Heartbeat(stampedAt time.Time) {
	c.lower(stampedAt)
}

func (c *Observed) Advance(arrivals *Monotonic, stampedAt time.Time) {
	c.lower(stampedAt)
	gap, broken := c.gapBefore(arrivals), c.brokenBy(arrivals, stampedAt)
	if broken || arrivals.Now().After(c.LastDataAt) {
		c.LowestAt = stampedAt
	}
	c.LastDataAt, c.SeenAt = arrivals.Now(), arrivals.Elapsed
	stoppedAt := c.Reading()
	c.Elapsed += min(gap, LongestStep)
	if broken {
		c.Pauses.resumed(stoppedAt, c.Reading())
	}
}

func (c *Observed) lower(stampedAt time.Time) {
	if stampedAt.Before(c.LowestAt) {
		c.LowestAt = stampedAt
	}
}

func (c *Observed) gapBefore(arrivals *Monotonic) time.Duration {
	if c.LastDataAt.IsZero() {
		return 0
	}
	return arrivals.Elapsed - c.SeenAt
}

func (c *Observed) brokenBy(arrivals *Monotonic, stampedAt time.Time) bool {
	return arrivals.Elapsed-c.SeenAt > LongestStep ||
		stampedAt.Sub(c.LowestAt) > LongestStep ||
		c.LastDataAt.Sub(c.LowestAt) > LongestStep
}

func (c *Observed) Moment() Moment {
	return Moment{
		Reading: c.Reading(),
		Pauses:  c.Pauses,
	}
}

func (c *Observed) Reading() Reading {
	return Reading(min(max(c.Elapsed/time.Second, 0), math.MaxUint32))
}

func (c *Observed) WriteCheckpoint(w *checkpoint.Writer) {
	w.Time(c.LastDataAt)
	w.Time(c.LowestAt)
	w.Duration(c.SeenAt)
	w.Duration(c.Elapsed)
	c.Pauses.writeCheckpoint(w)
}

func RestoreObserved(r *checkpoint.Reader, arrivals *Monotonic) Observed {
	if r.Version() < FirstObservedVersion {
		return Observed{}
	}
	restored := Observed{
		LastDataAt: r.Time(),
		LowestAt:   r.Time(),
		SeenAt:     r.Duration(),
		Elapsed:    r.Duration(),
	}
	if !restored.valid(arrivals) {
		r.Fail("observation clock is out of range")
	}
	restored.Pauses = readPauses(r, restored.Reading())
	return restored
}

func (c *Observed) valid(arrivals *Monotonic) bool {
	if c.LastDataAt.IsZero() {
		return *c == Observed{}
	}
	return within(c.Elapsed, longestElapsed) &&
		within(c.SeenAt, arrivals.Elapsed) &&
		!c.LowestAt.IsZero() &&
		!c.LowestAt.After(c.LastDataAt)
}

func within(value, limit time.Duration) bool {
	return value >= 0 && value <= limit
}
