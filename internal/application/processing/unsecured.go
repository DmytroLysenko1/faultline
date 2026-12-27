package processing

import (
	"sync/atomic"
	"time"
)

type FirstUnsecured struct {
	AppliedAt time.Time
	StampedAt time.Time
}

type unsecuredWork struct {
	open           FirstUnsecured
	spooled        FirstUnsecured
	spooledThrough uint64
}

func (w *unsecuredWork) first(committed uint64) FirstUnsecured {
	if w.spooledThrough > committed {
		return w.spooled
	}
	return w.open
}

type securedProgress struct {
	appliedThrough atomic.Uint64
	work           atomic.Pointer[unsecuredWork]
}

func (p *securedProgress) startAfter(committed uint64) {
	p.appliedThrough.Store(committed)
	p.work.Store(&unsecuredWork{})
}

func (p *securedProgress) applied(delivery Delivery, now time.Time) {
	p.appliedThrough.Store(delivery.Position().Sequence)
	before := p.work.Load()
	if !before.open.AppliedAt.IsZero() {
		return
	}
	p.work.Store(&unsecuredWork{
		open: FirstUnsecured{
			AppliedAt: now,
			StampedAt: delivery.Batch().StampedAt,
		},
		spooled:        before.spooled,
		spooledThrough: before.spooledThrough,
	})
}

func (p *securedProgress) unwritten() bool {
	return !p.work.Load().open.AppliedAt.IsZero()
}

func (p *securedProgress) spooled(through, committed uint64) {
	p.work.Store(&unsecuredWork{
		spooled:        p.work.Load().first(committed),
		spooledThrough: through,
	})
}
