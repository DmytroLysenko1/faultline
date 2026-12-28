package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type windowSink interface {
	Open(from, to time.Time, nodesFull bool, silent Pause)
	Row(row Row)
	Close()
}

type unwatched struct{}

func (unwatched) Open(time.Time, time.Time, bool, Pause) {}

func (unwatched) Row(Row) {}

func (unwatched) Close() {}

func (unwatched) Incomplete(resource.ServiceRef, Lateness) {}

func (t *Traffic) retireExpired(before stream.Mark, nodesFull bool) {
	if !before.Known {
		return
	}
	next, firstLive := t.firstLive(before), t.firstLive(t.watermark.Current)
	for window, found := t.oldestExpired(); found; window, found = t.oldestExpired() {
		t.passIdle(next, window.Start, nodesFull)
		t.retire(window, nodesFull)
		next = window.End
	}
	t.passIdle(next, firstLive, nodesFull)
	t.forgetPauses(firstLive)
}

func (t *Traffic) firstLive(mark stream.Mark) time.Time {
	return t.limits.Windows.FirstLive(mark.Time).Start
}

type expiredWindow struct {
	window stream.Window
	found  bool
}

func (e expiredWindow) orOlder(window stream.Window, found bool) expiredWindow {
	if !found || e.found && e.window.ID <= window.ID {
		return e
	}
	return expiredWindow{
		window: window,
		found:  true,
	}
}

func (t *Traffic) oldestExpired() (stream.Window, bool) {
	oldest := expiredWindow{}.orOlder(t.subjects.Expired()).orOlder(t.operations.Expired()).orOlder(t.overflow.Expired())
	return oldest.window, oldest.found
}

func (t *Traffic) passIdle(from, to time.Time, nodesFull bool) {
	covered := t.coveredFrom(from, to)
	if !covered.Before(to) {
		return
	}
	t.windows.Open(covered, to, nodesFull, t.silence(covered))
	t.windows.Close()
}

func (t *Traffic) retire(window stream.Window, nodesFull bool) {
	t.recording = t.coveredFrom(window.Start, window.End).Before(window.End)
	if !t.recording {
		t.release(window)
		return
	}
	t.windows.Open(window.Start, window.End, nodesFull, t.silence(window.Start))
	t.release(window)
	t.windows.Close()
}

func (t *Traffic) release(window stream.Window) {
	t.subjects.Retire(window)
	t.operations.Retire(window)
	t.overflow.Retire(window)
}

func (t *Traffic) coveredFrom(from, to time.Time) time.Time {
	known, covered := t.Continuity.Known(), t.limits.CompleteFrom(t.Continuity.Since)
	if known && !from.Before(covered) {
		return from
	}
	if !known || to.Before(covered) {
		covered = to
	}
	skipped := covered.Sub(from) / t.limits.Windows.Size
	t.Uncovered += uint64(max(skipped, 0))
	return covered
}

func (t *Traffic) give(row Row) {
	if !t.recording {
		return
	}
	row.traffic, row.turn = t, t.turn
	t.windows.Row(row)
	t.turn++
}
