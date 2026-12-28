package traffic

import (
	"slices"
	"time"
)

const (
	shortestPause = 15 * time.Second
	mostPauses    = 8
)

type Pause struct {
	From  time.Time
	Until time.Time
}

func (p Pause) length() time.Duration {
	return p.Until.Sub(p.From)
}

type Continuity struct {
	Since  time.Time
	Heard  time.Time
	Pauses []Pause
}

func (l *Limits) CompleteFrom(receivedAt time.Time) time.Time {
	lastPairing := receivedAt.Add(l.PairingTTL)
	watermark := lastPairing.Add(-l.Windows.Delay)
	return l.Windows.FirstPastHorizon(watermark).Start
}

func (t *Traffic) Continue(from Continuity) {
	from.Pauses = slices.Clone(from.Pauses)
	t.Continuity = from
}

func (t *Traffic) RestartAt(receivedAt time.Time) time.Time {
	t.Continuity = Continuity{
		Since: receivedAt,
		Heard: receivedAt,
	}
	return t.limits.CompleteFrom(receivedAt)
}

func (t *Traffic) HeardAt(receivedAt time.Time) {
	kept := &t.Continuity
	ended := Pause{
		From:  kept.Heard,
		Until: receivedAt,
	}
	if ended.length() >= shortestPause {
		kept.keep(ended)
	}
	kept.Heard = later(kept.Heard, receivedAt)
}

func (c *Continuity) Known() bool {
	return !c.Since.IsZero()
}

func (c *Continuity) covers(at time.Time) bool {
	return c.Known() && !c.Since.After(at)
}

func (c *Continuity) keep(ended Pause) {
	c.Pauses = slices.DeleteFunc(c.Pauses, func(kept Pause) bool {
		return kept.length() <= ended.length()
	})
	c.Pauses = append(c.Pauses[:min(len(c.Pauses), mostPauses-1)], ended)
}

func (t *Traffic) silence(windowStart time.Time) Pause {
	ongoing := Pause{
		From:  t.Continuity.Heard,
		Until: t.watermark.MaxReceivedAt.Time,
	}
	for _, ended := range t.Continuity.Pauses {
		if ended.length() > ongoing.length() && t.touches(ended, windowStart) {
			return ended
		}
	}
	if ongoing.length() < shortestPause {
		return Pause{}
	}
	return Pause{
		From: ongoing.From,
	}
}

func (t *Traffic) touches(ended Pause, windowStart time.Time) bool {
	return windowStart.Before(t.limits.CompleteFrom(ended.Until))
}

func (t *Traffic) forgetPauses(firstLive time.Time) {
	t.Continuity.Pauses = slices.DeleteFunc(t.Continuity.Pauses, func(ended Pause) bool {
		return !t.touches(ended, firstLive)
	})
}
