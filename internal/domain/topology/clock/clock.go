package clock

import "time"

type Stopwatch struct {
	Epoch      time.Time
	Started    bool
	Elapsed    time.Duration
	BehindFrom time.Time
}

func (c *Stopwatch) Advance(now time.Time) time.Duration {
	if !c.Started {
		c.Epoch, c.Started = now, true
	}
	reached := now.Sub(c.Epoch)
	if reached < c.Elapsed-LongestStep {
		c.fallBehind(now)
		return c.Elapsed
	}
	c.Elapsed, c.BehindFrom = max(c.Elapsed, reached), time.Time{}
	return c.Elapsed
}

func (c *Stopwatch) fallBehind(now time.Time) {
	if c.BehindFrom.IsZero() || now.Before(c.BehindFrom) {
		c.BehindFrom = now
		return
	}
	if now.Sub(c.BehindFrom) >= LongestStep {
		c.Epoch, c.BehindFrom = now.Add(-c.Elapsed), time.Time{}
	}
}

func (c *Stopwatch) AdvanceAtMost(longest time.Duration, now time.Time) time.Duration {
	if c.Started && now.Sub(c.Epoch)-c.Elapsed > longest {
		c.Epoch = now.Add(-c.Elapsed - longest)
	}
	return c.Advance(now)
}

func (c *Stopwatch) Now() time.Time {
	return c.Epoch.Add(c.Elapsed)
}
