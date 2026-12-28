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
	for i, pause := range c.Pauses {
		if !pause.From.Before(pause.Until) || pause.Until.After(c.Heard) {
			return fmt.Errorf("%w: pause %d is empty or ends after the last export", ErrBrokenContinuity, i)
		}
		if i > 0 && !pause.follows(c.Pauses[i-1]) {
			return fmt.Errorf("%w: pause %d does not follow a longer one", ErrBrokenContinuity, i)
		}
	}
	return nil
}

func (l *Limits) CompleteFrom(receivedAt time.Time) time.Time {
	lastPairing := receivedAt.Add(l.PairingTTL)
	watermark := lastPairing.Add(-l.Windows.Delay)
	return l.Windows.FirstPastHorizon(watermark).Start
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
		kept = Continuity{}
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
