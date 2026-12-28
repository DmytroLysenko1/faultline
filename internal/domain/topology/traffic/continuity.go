package traffic

import (
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
)

const (
	ShortestPause = 15 * time.Second
	mostPauses    = 8
)

type Pause struct {
	From  time.Time
	Until time.Time
}

func (p Pause) length() time.Duration {
	return p.Until.Sub(p.From)
}

func (p Pause) longEnough() bool {
	return p.length() >= ShortestPause
}

type Continuity struct {
	Since  time.Time
	Heard  time.Time
	Pauses []Pause
}

func (c *Continuity) Known() bool {
	return !c.Since.IsZero()
}

func (c *Continuity) covers(at time.Time) bool {
	return c.Known() && !c.Since.After(at)
}

func (c *Continuity) Follow(received *batch.Batch, adjacent bool) {
	if !c.Known() && received.Heartbeat {
		return
	}
	if !c.Known() || !adjacent {
		c.restart(received)
		return
	}
	if !received.Heartbeat {
		c.hear(received.ReceivedAt)
	}
}

func (c *Continuity) restart(received *batch.Batch) {
	heard := received.ReceivedAt
	if received.Heartbeat {
		heard = c.Heard
	}
	*c = Continuity{
		Since: later(received.StampedAt, received.ReceivedAt),
		Heard: heard,
	}
}

func (c *Continuity) hear(receivedAt time.Time) {
	ended := Pause{
		From:  c.Heard,
		Until: receivedAt,
	}
	if ended.longEnough() {
		c.keep(ended)
	}
	c.Heard = later(c.Heard, receivedAt)
}

func (c *Continuity) keep(ended Pause) {
	c.Pauses = slices.DeleteFunc(c.Pauses, func(kept Pause) bool {
		return kept.length() <= ended.length()
	})
	c.Pauses = append(c.Pauses[:min(len(c.Pauses), mostPauses-1)], ended)
}

func (c *Continuity) Clone() Continuity {
	return Continuity{
		Since:  c.Since,
		Heard:  c.Heard,
		Pauses: slices.Clone(c.Pauses),
	}
}

func (l *Limits) CompleteFrom(receivedAt time.Time) time.Time {
	lastPairing := receivedAt.Add(l.PairingTTL)
	watermark := lastPairing.Add(-l.Windows.Delay)
	return l.Windows.FirstPastHorizon(watermark).Start
}

func (t *Traffic) Continue(from Continuity) {
	t.Continuity = from.Clone()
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
	if !ongoing.longEnough() {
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
