package feed

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/sync/semaphore"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	stressedRecords = 400_000
	poisonEvery     = 7
	heldAtOnce      = 5
	edgeRounds      = 60_000
	edgeRecords     = 2*marksPerBlock + 2
	edgeHeld        = marksPerBlock - 5
	snapshotWithin  = 5 * time.Second
)

var errBrokenProgress = errors.New("progress broke its promise")

func stampedAs(sequence uint64) *message {
	return &message{
		sequence: sequence,
		stamped:  time.Unix(int64(sequence), 0),
	}
}

func finishBlocks(made *progress, blocks int) {
	for sequence := range uint64(blocks * marksPerBlock) {
		made.queued(stampedAs(sequence + 1)).finished.Store(true)
	}
}

func heldBlocks(made *progress, atMost int) int {
	held := 0
	for block := made.oldest.Load(); block != nil && held <= atMost; block = block.next.Load() {
		held++
	}
	return held
}

func TestFinishedBlocksStopNeitherTheWriterNorTheReader(t *testing.T) {
	made := progressAfter(0)
	taken := make(chan tail.Progress, 1)
	go func() {
		finishBlocks(made, 3)
		taken <- made.snapshot()
	}()

	waittest.EventuallyWithin(t, "three blocks written and read", snapshotWithin, func() bool {
		return len(taken) == 1
	})
}

func TestFinishedRecordsGiveTheirBlocksBack(t *testing.T) {
	const written = 10
	tests := []struct {
		name string
		args func(first *mark)
		want int
	}{
		{
			name: "every record finished",
			args: func(first *mark) {
				first.finished.Store(true)
			},
			want: 2,
		},
		{
			name: "the first record is held",
			args: func(*mark) {},
			want: written + 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			made := progressAfter(0)
			tt.args(made.queued(stampedAs(1)))

			finishBlocks(made, written)

			if got := heldBlocks(made, written+1); got != tt.want {
				t.Errorf("%d blocks are held, want %d", got, tt.want)
			}
		})
	}
}

func TestAReusedBlockSaysNothingOfItsPast(t *testing.T) {
	made := progressAfter(0)
	finishBlocks(made, 2)
	first := made.oldest.Load()

	made.grow()

	if made.newest != first {
		t.Fatal("the finished block is not used again")
	}
	if made.newest.next.Load() != nil {
		t.Fatal("the newest block has a block behind it, so a reader never ends")
	}
	want := tail.Progress{
		ReadThrough:     2 * marksPerBlock,
		FinishedThrough: 2 * marksPerBlock,
	}
	if diff := cmp.Diff(want, made.snapshot()); diff != "" {
		t.Errorf("progress before the block has a record (-want +got):\n%s", diff)
	}
}

func TestProgressFollowsARecordFromItsReadingToItsEnd(t *testing.T) {
	const restored = 41
	tests := []struct {
		name string
		args func(p *progress)
		want tail.Progress
	}{
		{
			name: "a restored life has read nothing yet",
			args: func(*progress) {},
			want: tail.Progress{
				ReadThrough:     41,
				FinishedThrough: 41,
			},
		},
		{
			name: "a record read and not yet queued waits",
			args: func(p *progress) {
				p.reading(stampedAs(42))
			},
			want: tail.Progress{
				ReadThrough:     42,
				ReadStamp:       time.Unix(42, 0),
				FinishedThrough: 41,
				WaitingSince:    time.Unix(42, 0),
			},
		},
		{
			name: "a queued record waits for its release",
			args: func(p *progress) {
				p.reading(stampedAs(42))
				p.queued(stampedAs(42))
			},
			want: tail.Progress{
				ReadThrough:     42,
				FinishedThrough: 41,
				WaitingSince:    time.Unix(42, 0),
			},
		},
		{
			name: "a released record is finished",
			args: func(p *progress) {
				p.reading(stampedAs(42))
				p.queued(stampedAs(42)).finished.Store(true)
			},
			want: tail.Progress{
				ReadThrough:     42,
				ReadStamp:       time.Unix(42, 0),
				FinishedThrough: 42,
			},
		},
		{
			name: "a dead lettered record is finished",
			args: func(p *progress) {
				p.reading(stampedAs(42))
				p.rejected(42)
			},
			want: tail.Progress{
				ReadThrough:     42,
				ReadStamp:       time.Unix(42, 0),
				FinishedThrough: 42,
			},
		},
		{
			name: "a dead lettered record behind a held one does not finish the held one",
			args: func(p *progress) {
				p.reading(stampedAs(42))
				p.queued(stampedAs(42))
				p.reading(stampedAs(43))
				p.rejected(43)
			},
			want: tail.Progress{
				ReadThrough:     43,
				FinishedThrough: 41,
				WaitingSince:    time.Unix(42, 0),
			},
		},
		{
			name: "records released out of order finish through the first one held",
			args: func(p *progress) {
				p.queued(stampedAs(42)).finished.Store(true)
				p.queued(stampedAs(43))
				p.queued(stampedAs(44)).finished.Store(true)
			},
			want: tail.Progress{
				ReadThrough:     44,
				FinishedThrough: 42,
				WaitingSince:    time.Unix(43, 0),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			made := progressAfter(restored)

			tt.args(made)

			if diff := cmp.Diff(tt.want, made.snapshot()); diff != "" {
				t.Errorf("progress (-want +got):\n%s", diff)
			}
		})
	}
}

type releaseWitness struct {
	progress *progress
	starting atomic.Uint64
	released atomic.Uint64
	finished uint64
}

func (w *releaseWitness) feedAll(out chan<- *delivery) {
	defer close(out)
	stats, credit := &counters{}, semaphore.NewWeighted(1)
	for sequence := uint64(1); sequence <= stressedRecords; sequence++ {
		next := stampedAs(sequence)
		w.progress.reading(next)
		if sequence%poisonEvery == 0 {
			w.progress.rejected(sequence)
			continue
		}
		out <- &delivery{
			credit:   credit,
			counters: stats,
			mark:     w.progress.queued(next),
		}
	}
}

func (w *releaseWitness) releaseAll(in <-chan *delivery) {
	held := make([]*delivery, 0, heldAtOnce)
	for next := range in {
		held = append(held, next)
		if len(held) == heldAtOnce {
			w.release(held)
			held = held[:0]
		}
	}
	w.release(held)
}

func (w *releaseWitness) release(held []*delivery) {
	for _, each := range held {
		sequence := each.mark.sequence.Load()
		w.starting.Store(sequence)
		each.Release()
		w.released.Store(sequence)
	}
}

func (w *releaseWitness) check() error {
	low := w.released.Load()
	found := w.progress.snapshot()
	next := w.starting.Load() + 1
	if next%poisonEvery == 0 {
		next++
	}
	if found.FinishedThrough >= next {
		return fmt.Errorf("finished %d while the release of %d had not begun: %w", found.FinishedThrough, next, errBrokenProgress)
	}
	if found.FinishedThrough < max(low, w.finished) {
		return fmt.Errorf("finished %d after %d: %w", found.FinishedThrough, max(low, w.finished), errBrokenProgress)
	}
	if found.WaitingSince.IsZero() != (found.ReadThrough == found.FinishedThrough) {
		return fmt.Errorf("read %d, finished %d, waiting since %s: %w",
			found.ReadThrough, found.FinishedThrough, found.WaitingSince, errBrokenProgress)
	}
	w.finished = found.FinishedThrough
	return nil
}

func (w *releaseWitness) checkUntil(ended <-chan struct{}) error {
	for {
		if err := w.check(); err != nil {
			return err
		}
		select {
		case <-ended:
			return w.check()
		default:
		}
	}
}

func TestProgressNeverClaimsAnUnreleasedRecord(t *testing.T) {
	witness := &releaseWitness{
		progress: progressAfter(0),
	}
	out := make(chan *delivery, queuedDeliveries)
	var working sync.WaitGroup
	working.Go(func() {
		witness.feedAll(out)
	})
	working.Go(func() {
		witness.releaseAll(out)
	})
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		working.Wait()
	}()
	broken := witness.checkUntil(ended)
	<-ended

	if broken != nil {
		t.Errorf("a snapshot lied: %v", broken)
	}
	want := tail.Progress{
		ReadThrough:     stressedRecords,
		ReadStamp:       time.Unix(stressedRecords, 0),
		FinishedThrough: stressedRecords,
	}
	if diff := cmp.Diff(want, witness.progress.snapshot()); diff != "" {
		t.Errorf("progress at the end (-want +got):\n%s", diff)
	}
}

func claimsAHeldRecord() bool {
	made := progressAfter(0)
	var writing sync.WaitGroup
	writing.Go(func() {
		for sequence := uint64(1); sequence <= edgeRecords; sequence++ {
			queued := made.queued(stampedAs(sequence))
			if sequence < edgeHeld {
				queued.finished.Store(true)
			}
		}
	})
	defer writing.Wait()
	for made.settled.Load() < edgeRecords {
		if made.snapshot().FinishedThrough >= edgeHeld {
			return true
		}
		runtime.Gosched()
	}
	return false
}

func TestProgressAtTheEdgeOfABlock(t *testing.T) {
	wrong := 0
	for range edgeRounds {
		if claimsAHeldRecord() {
			wrong++
		}
	}
	if wrong > 0 {
		t.Errorf("%d of %d rounds claim a record that is still held, want 0", wrong, edgeRounds)
	}
}

func TestAReleasedRecordIsNotKeptInMemory(t *testing.T) {
	made := progressAfter(0)
	held := &delivery{
		credit:   semaphore.NewWeighted(1),
		counters: &counters{},
		mark:     made.queued(stampedAs(1)),
	}
	kept := weak.Make(held)
	held.Release()

	runtime.GC()

	if kept.Value() != nil {
		t.Error("the released record is still reachable, want it collected")
	}
	runtime.KeepAlive(made)
}
