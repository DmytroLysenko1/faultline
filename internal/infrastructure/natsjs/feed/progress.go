package feed

import (
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

const marksPerBlock = 64

type mark struct {
	sequence atomic.Uint64
	stamped  atomic.Int64
	finished atomic.Bool
}

type markBlock struct {
	marks   [marksPerBlock]mark
	written atomic.Uint32
	next    atomic.Pointer[markBlock]
}

func (b *markBlock) firstWaiting() *mark {
	for slot := range b.written.Load() {
		if !b.marks[slot].finished.Load() {
			return &b.marks[slot]
		}
	}
	return nil
}

func (b *markBlock) reset() {
	b.written.Store(0)
	b.next.Store(nil)
	for slot := range b.marks {
		b.marks[slot].finished.Store(false)
	}
}

type progress struct {
	read    atomic.Uint64
	stamped atomic.Int64
	settled atomic.Uint64
	oldest  atomic.Pointer[markBlock]
	retired atomic.Uint64
	newest  *markBlock
	spare   *markBlock
}

func progressAfter(sequence uint64) *progress {
	first := &markBlock{}
	created := &progress{
		newest: first,
	}
	created.oldest.Store(first)
	created.read.Store(sequence)
	created.settled.Store(sequence)
	return created
}

func (p *progress) reading(next *message) {
	p.stamped.Store(next.stamped.UnixNano())
	p.read.Store(next.sequence)
}

func (p *progress) rejected(sequence uint64) {
	p.settled.Store(sequence)
}

func (p *progress) queued(next *message) *mark {
	slot := p.newest.written.Load()
	if slot == marksPerBlock {
		p.grow()
		slot = 0
	}
	made := &p.newest.marks[slot]
	made.sequence.Store(next.sequence)
	made.stamped.Store(next.stamped.UnixNano())
	p.newest.written.Store(slot + 1)
	p.settled.Store(next.sequence)
	return made
}

func (p *progress) grow() {
	p.retireFinished()
	fresh := p.spare
	p.spare = nil
	if fresh == nil {
		fresh = &markBlock{}
	}
	fresh.reset()
	p.newest.next.Store(fresh)
	p.newest = fresh
}

func (p *progress) retireFinished() {
	for {
		head := p.oldest.Load()
		if head == p.newest || head.firstWaiting() != nil {
			return
		}
		p.oldest.Store(head.next.Load())
		p.retired.Add(1)
		p.spare = head
	}
}

func (p *progress) snapshot() tail.Progress {
	for {
		before := p.retired.Load()
		found := p.observe()
		if p.retired.Load() == before {
			return found
		}
	}
}

func (p *progress) observe() tail.Progress {
	read, stamped := p.read.Load(), p.stamped.Load()
	settled := p.settled.Load()
	found := tail.Progress{
		ReadThrough:     max(read, settled),
		FinishedThrough: settled,
	}
	if waiting, since, held := p.oldestWaiting(); held {
		found.ReadThrough = max(found.ReadThrough, waiting)
		found.FinishedThrough = waiting - 1
		found.WaitingSince = since
		return found
	}
	if stamped != 0 {
		found.ReadStamp = time.Unix(0, stamped)
	}
	if read > settled {
		found.WaitingSince = found.ReadStamp
	}
	return found
}

func (p *progress) oldestWaiting() (uint64, time.Time, bool) {
	block := p.oldest.Load()
	for block != nil {
		following := block.next.Load()
		if waiting := block.firstWaiting(); waiting != nil {
			return waiting.sequence.Load(), time.Unix(0, waiting.stamped.Load()), true
		}
		block = following
	}
	return 0, time.Time{}, false
}
