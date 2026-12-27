package checkpoint

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func TestAFreeSlotShowsItsCommit(t *testing.T) {
	w := startWorld(t)
	sink, retention := w.started(t)
	var held atomic.Bool
	retention.taken = func() {
		w.store.mu.Lock()
		held.Store(true)
	}
	if err := spoolCheckpoint(t, sink, firstPosition, checkpointImage(t)); err != nil {
		t.Fatalf("spool the checkpoint: %v", err)
	}
	waittest.Eventually(t, "the journal is told of the commit", held.Load)
	defer w.store.mu.Unlock()

	waittest.Eventually(t, "the commit shows while the slot cannot be freed", func() bool {
		return sink.CommittedThrough() == firstPosition
	})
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
