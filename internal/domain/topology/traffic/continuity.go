package traffic

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	ShortestPause = 15 * time.Second
	MostPauses    = 8
)

var ErrBrokenContinuity = errors.New("continuity of the windows is broken")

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

func (p Pause) follows(longer Pause) bool {
	return !p.From.Before(longer.Until) && p.length() < longer.length()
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

func (c *Continuity) Forget() {
	*c = Continuity{}
}

func (c *Continuity) Follow(received *batch.Batch, adjacent bool) {
	switch {
	case c.Known() && adjacent:
		c.hear(received)
	case c.Known() || !received.Heartbeat:
		c.restart(received)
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

func (c *Continuity) hear(received *batch.Batch) {
	if received.Heartbeat {
		return
	}
	ended := Pause{
		From:  c.Heard,
		Until: received.ReceivedAt,
	}
	if ended.longEnough() {
		c.keep(ended)
	}
	c.Heard = later(c.Heard, received.ReceivedAt)
}

func (c *Continuity) keep(ended Pause) {
	c.Pauses = slices.DeleteFunc(c.Pauses, func(kept Pause) bool {
		return kept.length() <= ended.length()
	})
	c.Pauses = append(c.Pauses[:min(len(c.Pauses), MostPauses-1)], ended)
}

func (c *Continuity) Clone() Continuity {
	return Continuity{
		Since:  c.Since,
		Heard:  c.Heard,
		Pauses: slices.Clone(c.Pauses),
	}
}

func (c *Continuity) validate() error {
	if c.Since.IsZero() != c.Heard.IsZero() {
		return fmt.Errorf("%w: only one of its start and its last export is known", ErrBrokenContinuity)
	}
	if len(c.Pauses) > MostPauses {
		return fmt.Errorf("%w: %d pauses, at most %d are kept", ErrBrokenContinuity, len(c.Pauses), MostPauses)
	}
	return c.checkPauses()
}

func (c *Continuity) checkPauses() error {
	for i := range c.Pauses {
		if flaw := c.flawOf(i); flaw != "" {
			return fmt.Errorf("%w: pause %d of %d %s", ErrBrokenContinuity, i+1, len(c.Pauses), flaw)
		}
	}
	return nil
}

func (c *Continuity) flawOf(i int) string {
	pause := c.Pauses[i]
	switch {
	case !pause.longEnough():
		return fmt.Sprintf("is shorter than %s", ShortestPause)
	case pause.Until.After(c.Heard):
		return "ends after the last export"
	case i > 0 && !pause.follows(c.Pauses[i-1]):
		return "is not both later and shorter than the one before it"
	}
	return ""
}

func (l *Limits) CompleteFrom(receivedAt time.Time) time.Time {
	lastPairing := receivedAt.Add(l.PairingTTL)
	return l.Windows.FirstPastHorizon(l.Windows.WatermarkAt(lastPairing)).Start
}

func (t *Traffic) Resume(kept Continuity, stampedAt time.Time) error {
	if err := kept.validate(); err != nil {
		return fmt.Errorf("%w: %w", checkpoint.ErrCorrupt, err)
	}
	receivedAt := t.watermark.MaxReceivedAt.Time
	if kept.Heard.After(receivedAt) {
		return fmt.Errorf("%w: %w: its last export came at %s, the newest record at %s", checkpoint.ErrCorrupt,
			ErrBrokenContinuity, kept.Heard, receivedAt)
	}
	if kept.Since.After(later(receivedAt, stampedAt)) {
		kept.Forget()
	}
	t.Continuity = kept.Clone()
	return nil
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
