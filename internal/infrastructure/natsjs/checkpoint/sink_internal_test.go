package checkpoint

import (
	"errors"
	"runtime"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
)

const swappedCheckpoints = 100

func (u *uploader) uploading() bool {
	u.store.mu.Lock()
	defer u.store.mu.Unlock()
	return u.slots > 0
}

func TestAFreeSlotShowsItsCommit(t *testing.T) {
	w := startWorld(t)
	sink, _ := w.started(t)
	image := checkpointImage(t)
	behind := 0
	for position := uint64(1); position <= swappedCheckpoints; position++ {
		if err := spoolCheckpoint(t, sink, position, image); err != nil {
			t.Fatalf("spool the checkpoint through %d: %v", position, err)
		}
		for sink.up.uploading() {
			runtime.Gosched()
		}
		if sink.CommittedThrough() != position {
			behind++
		}
	}
	if behind > 0 {
		t.Errorf("%d of %d free slots hide their commit, want 0", behind, swappedCheckpoints)
	}
}

func TestARejectedCheckpointMovesNothing(t *testing.T) {
	w := startWorld(t)
	sink, _ := w.started(t)
	w.spoolAndSettle(t, sink, firstPosition, committedThrough(firstPosition))
	w.lease.set(false)

	err := spoolCheckpoint(t, sink, secondPosition, checkpointImage(t))

	if !errors.Is(err, processing.ErrCheckpointBusy) {
		t.Errorf("spool without the lease = %v, want %v", err, processing.ErrCheckpointBusy)
	}
	if got := sink.CommittedThrough(); got != firstPosition {
		t.Errorf("committed through %d after a refusal, want %d", got, firstPosition)
	}
}
