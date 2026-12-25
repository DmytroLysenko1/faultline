package clock

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const LongestStep = 35 * time.Second

type Observed struct {
	Arrivals   Stopwatch
	LastDataAt time.Time
	LowestAt   time.Time
	SeenAt     time.Duration
	Elapsed    time.Duration
	Pauses     Pauses
}

func (c *Observed) Heartbeat(stampedAt time.Time) {
	c.arrive(stampedAt)
}

func (c *Observed) Advance(stampedAt time.Time) {
	c.arrive(stampedAt)
	gap, broken := c.gap(), c.brokenBy(stampedAt)
	if broken || c.Arrivals.Now().After(c.LastDataAt) {
		c.LowestAt = stampedAt
	}
	c.LastDataAt, c.SeenAt = c.Arrivals.Now(), c.Arrivals.Elapsed
	stoppedAt := c.Reading()
	c.Elapsed += min(gap, LongestStep)
	if broken {
		c.Pauses.resumed(stoppedAt, c.Reading())
	}
}

func (c *Observed) arrive(stampedAt time.Time) {
	c.Arrivals.Advance(stampedAt)
	if stampedAt.Before(c.LowestAt) {
		c.LowestAt = stampedAt
	}
}

func (c *Observed) gap() time.Duration {
	if c.LastDataAt.IsZero() {
		return 0
	}
	return c.Arrivals.Elapsed - c.SeenAt
}

func (c *Observed) brokenBy(stampedAt time.Time) bool {
	return c.gap() > LongestStep ||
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
	c.Arrivals.WriteCheckpoint(w)
	w.Time(c.LastDataAt)
	w.Time(c.LowestAt)
	w.Duration(c.SeenAt)
	w.Duration(c.Elapsed)
	c.Pauses.writeCheckpoint(w)
}

func RestoreObserved(r *checkpoint.Reader) Observed {
	arrivals := Restore(r)
	if !HasAgeing(r) {
		return Observed{
			Arrivals: arrivals,
		}
	}
	restored := Observed{
		Arrivals:   arrivals,
		LastDataAt: r.Time(),
		LowestAt:   r.Time(),
		SeenAt:     r.Duration(),
		Elapsed:    r.Duration(),
	}
	if !restored.valid() {
		r.Fail("observation clock is out of range")
	}
	restored.Pauses = readPauses(r, restored.Reading())
	return restored
}

func (c *Observed) valid() bool {
	if c.LastDataAt.IsZero() {
		return *c == Observed{
			Arrivals: c.Arrivals,
		}
	}
	return c.spansFit() && c.stampsFit()
}

func (c *Observed) spansFit() bool {
	return within(c.SeenAt, c.Arrivals.Elapsed) && within(c.Elapsed, min(c.SeenAt, LongestAgeing))
}

func (c *Observed) stampsFit() bool {
	return stampable(c.LastDataAt) && stampable(c.LowestAt) && !c.LowestAt.After(c.LastDataAt)
}
