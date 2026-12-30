package throttle

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type clock interface {
	Now() time.Time
}

type Suppressed struct {
	Events int64
	Weight int64
}

func (s Suppressed) with(weight int64) Suppressed {
	return Suppressed{
		Events: s.Events + 1,
		Weight: s.Weight + weight,
	}
}

func (s Suppressed) Requests() slog.Attr {
	return slog.Int64("suppressed_requests", s.Events)
}

type Throttle struct {
	interval time.Duration
	clock    clock
	lock     sync.Mutex
	written  bool
	last     time.Time
	pending  Suppressed
}

func New(interval time.Duration, clock clock) *Throttle {
	return &Throttle{
		interval: interval,
		clock:    clock,
	}
}

func (t *Throttle) Admit() (Suppressed, bool) {
	return t.AdmitWeight(0)
}

func (t *Throttle) AdmitWeight(weight int64) (Suppressed, bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	now := t.clock.Now()
	if t.written && now.Sub(t.last) < t.interval {
		t.pending = t.pending.with(weight)
		return Suppressed{}, false
	}
	suppressed := t.pending
	t.pending = Suppressed{}
	t.written = true
	t.last = now
	return suppressed, true
}

func (t *Throttle) Log(
	ctx context.Context,
	logger *slog.Logger,
	level slog.Level,
	event string,
	attrs func(Suppressed) []slog.Attr,
) {
	suppressed, admitted := t.Admit()
	if !admitted {
		return
	}
	logger.LogAttrs(ctx, level, event, attrs(suppressed)...)
}

func (t *Throttle) Drain() Suppressed {
	t.lock.Lock()
	defer t.lock.Unlock()
	suppressed := t.pending
	t.pending = Suppressed{}
	return suppressed
}
