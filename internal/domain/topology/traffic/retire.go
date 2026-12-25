package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type windowSink interface {
	Open(from, to time.Time, nodesFull bool, silent Pause)
	Row(row *Row)
	Close()
}

type unwatched struct{}

func (unwatched) Open(time.Time, time.Time, bool, Pause) {}

func (unwatched) Row(*Row) {}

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
	return t.subjects.FirstLive(mark.Time).Start
}

func (t *Traffic) oldestExpired() (stream.Window, bool) {
	oldest, found := t.subjects.Expired()
	if window, expired := t.operations.Expired(); expired && (!found || window.ID < oldest.ID) {
		oldest, found = window, true
	}
	if window, expired := t.overflow.Expired(); expired && (!found || window.ID < oldest.ID) {
		oldest, found = window, true
	}
	return oldest, found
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
	t.Uncovered += uint64(covered.Sub(from) / t.limits.Windows.Size)
	return covered
}

func (t *Traffic) give(row *Row) {
	if !t.recording {
		return
	}
	t.row = *row
	t.row.traffic = t
	t.windows.Row(&t.row)
}
