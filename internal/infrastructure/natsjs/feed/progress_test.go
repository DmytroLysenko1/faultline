package feed_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

type lagWatch struct {
	live     *live
	opened   *feed.Feed
	standing *tail.Standing
}

type seenLag struct {
	Zero     bool
	Pending  uint64
	Finished uint64
}

func watchLag(t *testing.T, nodes int) *lagWatch {
	t.Helper()
	l := startLive(t, nodes, nodes)
	return &lagWatch{
		live:     l,
		opened:   l.open(t, feed.Start{}, optionsOf(l.topology)),
		standing: tail.StandingAt(0),
	}
}

func (w *lagWatch) expect(t *testing.T, step string, want seenLag) {
	t.Helper()
	reading, err := tail.Read(t.Context(), w.live.raw, w.live.topology, 0, clock.System{})
	if err != nil {
		t.Fatalf("%s: read the tail: %v", step, err)
	}
	progress := w.opened.Progress()
	w.standing = w.standing.After(reading, progress.FinishedThrough)
	lag := w.standing.Lag(reading.TakenAt, reading, &progress)
	got := seenLag{
		Zero:     lag.AtMost == 0,
		Pending:  reading.Pending(progress.FinishedThrough),
		Finished: progress.FinishedThrough,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("%s: lag %+v (-want +got):\n%s", step, lag, diff)
	}
}

func hold(t *testing.T, opened *feed.Feed, count int) []processing.Delivery {
	t.Helper()
	var held []processing.Delivery
	for len(held) < count {
		deliveries, err := opened.Receive(t.Context(), min(receiveLimit, count-len(held)), receiveWait)
		if err != nil {
			t.Fatalf("Receive after %d of %d: %v", len(held), count, err)
		}
		held = append(held, deliveries...)
	}
	return held
}

func (w *lagWatch) awaitRead(t *testing.T, through uint64) {
	t.Helper()
	waittest.Eventually(t, "the feed reads through the tail", func() bool {
		return w.opened.Progress().ReadThrough == through
	})
}

func (w *lagWatch) goodRecords(t *testing.T) {
	t.Helper()
	w.expect(t, "an empty stream", seenLag{
		Zero: true,
	})
	w.live.publishMany(t, 5, 0)
	w.awaitRead(t, 5)
	w.expect(t, "read and not taken", seenLag{
		Pending: 5,
	})
	held := hold(t, w.opened, 5)
	w.expect(t, "taken and not released", seenLag{
		Pending: 5,
	})
	released(held[1:])
	w.expect(t, "the first one is still held", seenLag{
		Pending: 5,
	})
	held[0].Release()
	w.expect(t, "everything released", seenLag{
		Zero:     true,
		Finished: 5,
	})
}

func (w *lagWatch) corruptRecords(t *testing.T) {
	t.Helper()
	w.live.publishRaw(t, []byte(garbage))
	waittest.Eventually(t, "the corrupt record is dead lettered", func() bool {
		return w.opened.Stats().DeadLettered == 1
	})
	w.expect(t, "a corrupt record in the DLQ", seenLag{
		Zero:     true,
		Finished: 6,
	})
	if err := w.live.raw.DeleteStream(t.Context(), natsjs.DeadLetterStream); err != nil {
		t.Fatalf("delete the DLQ: %v", err)
	}
	w.live.publishRaw(t, []byte(garbage+garbage))
	waittest.Eventually(t, "the feed stalls on the missing DLQ", func() bool {
		return !w.opened.Stats().DeadLetterStalled.IsZero()
	})
	w.live.publishFrom(t, 100)
	w.expect(t, "a corrupt record waits for the DLQ", seenLag{
		Pending:  2,
		Finished: 6,
	})
	w.live.ensure(t)
	held := hold(t, w.opened, 1)
	w.expect(t, "the record behind it is held", seenLag{
		Pending:  1,
		Finished: 7,
	})
	held[0].Release()
	w.expect(t, "the record behind it is released", seenLag{
		Zero:     true,
		Finished: 8,
	})
}

func (w *lagWatch) manyRecords(t *testing.T) {
	t.Helper()
	w.live.publishMany(t, 200, traceStride)
	released(hold(t, w.opened, 60))
	w.expect(t, "the queue is full and the tail is not read", seenLag{
		Pending:  140,
		Finished: 68,
	})
	rest := hold(t, w.opened, 140)
	released(rest[:139])
	w.expect(t, "all but the last one", seenLag{
		Pending:  1,
		Finished: 207,
	})
	rest[139].Release()
	w.expect(t, "all of them", seenLag{
		Zero:     true,
		Finished: 208,
	})
}

func TestLagIsZeroOnlyWhenEverythingUpToTheTailIsFinished(t *testing.T) {
	tests := []struct {
		name string
		args int
	}{
		{
			name: "one node",
			args: singleNode,
		},
		{
			name: "three nodes",
			args: threeNodes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			watch := watchLag(t, tt.args)
			watch.goodRecords(t)
			watch.corruptRecords(t)
			watch.manyRecords(t)
		})
	}
}

func TestReplayedMeansWhatLayThereAtOpenIsFinished(t *testing.T) {
	type replayed struct {
		Through uint64
		Done    bool
	}
	expect := func(t *testing.T, step string, opened *feed.Feed, want replayed) {
		t.Helper()
		var got replayed
		got.Through, got.Done = opened.Replayed()
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("%s (-want +got):\n%s", step, diff)
		}
	}
	l := startLive(t, singleNode, oneReplica)
	expect(t, "an empty journal has nothing to replay", l.open(t, feed.Start{}, optionsOf(l.topology)), replayed{
		Done: true,
	})

	l.publishMany(t, 5, 0)
	opened := l.open(t, feed.Start{}, optionsOf(l.topology))
	held := hold(t, opened, 5)
	expect(t, "records read and not released are not replayed", opened, replayed{
		Through: 5,
	})
	released(held)
	l.publishMany(t, 3, 100)
	expect(t, "records written after the open do not count", opened, replayed{
		Through: 5,
		Done:    true,
	})

	l.purgeBelow(t, 9)
	restored := feed.Start{
		After: processing.Position{
			Sequence: 8,
		},
		ReceivedAt: time.Now(),
	}
	expect(t, "a purged journal has nothing behind the checkpoint", l.open(t, restored, optionsOf(l.topology)), replayed{
		Through: 8,
		Done:    true,
	})
}
