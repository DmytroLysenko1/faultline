package stream

import "time"

func (w *Windows[K, C]) Begin(mark Mark, anchor time.Time) {
	if w.batch.open {
		panic("stream: Begin while a batch is open")
	}
	if !mark.Known && !w.batch.known {
		w.batch.open = true
		return
	}
	w.advanceTo(w.monotonicMark(mark))
	w.batch.open = true
	w.batch.anchorID = w.clampToHorizon(w.cfg.windowID(anchor))
	w.finalizeDue()
}

func (w *Windows[K, C]) advanceTo(nanos int64) {
	unreleased := w.expiredBefore(w.batch.firstLive)
	w.batch = w.batchAt(nanos)
	if unreleased > 0 && w.expiredBefore(w.batch.firstLive) > unreleased {
		panic("stream: a window expires while an expired one is not retired")
	}
}

func (w *Windows[K, C]) batchAt(nanos int64) batchState {
	size := int64(w.cfg.Size)
	dropBelow := nanos - int64(w.cfg.AllowedLateness)
	return batchState{
		known:     true,
		markNanos: nanos,
		dropBelow: dropBelow,
		openFrom:  floorDiv(nanos, size),
		firstLive: floorDiv(dropBelow, size),
	}
}

func (w *Windows[K, C]) monotonicMark(mark Mark) int64 {
	if !mark.Known {
		return w.batch.markNanos
	}
	nanos := w.nanos.saturated(mark.Time)
	if w.batch.known {
		return max(nanos, w.batch.markNanos)
	}
	return nanos
}

func (w *Windows[K, C]) StandsAt(mark Mark) bool {
	if !w.batch.known || !mark.Known {
		return w.batch.known == mark.Known
	}
	return w.batch.markNanos == w.nanos.saturated(mark.Time)
}

func (w *Windows[K, C]) Reaches(startNanos int64) bool {
	return w.batch.known && floorDiv(startNanos, int64(w.cfg.Size)) < w.horizonEnd()
}

func (w *Windows[K, C]) End() {
	w.mustBeInBatch()
	for _, ref := range w.late {
		w.emitLate(ref)
	}
	w.late = w.late[:0]
	w.batch.open = false
}

func (w *Windows[K, C]) FireEarly(reached time.Time) {
	if !w.early {
		return
	}
	last := w.cfg.windowID(reached)
	for _, position := range w.liveBucketsInOrder() {
		if b := &w.buckets[position]; !b.final && b.windowID <= last {
			w.emitEarly(position)
		}
	}
}

func (w *Windows[K, C]) Expired() (Window, bool) {
	position, found := w.oldestLive()
	if !found || w.buckets[position].windowID >= w.batch.firstLive {
		return Window{}, false
	}
	return w.cfg.window(w.buckets[position].windowID), true
}

func (w *Windows[K, C]) Retire(window Window) {
	if window.ID >= w.batch.firstLive {
		panic("stream: Retire of a window that has not expired")
	}
	position := int(floorMod(window.ID, w.slotsPer))
	if b := &w.buckets[position]; b.live && b.windowID == window.ID {
		w.retire(position)
	}
}

func (w *Windows[K, C]) FirstLive(mark time.Time) Window {
	return w.cfg.window(w.batchAt(w.nanos.saturated(mark)).firstLive)
}

func (w *Windows[K, C]) expiredBefore(firstLive int64) int {
	count := 0
	for position := range w.buckets {
		if b := &w.buckets[position]; b.live && b.windowID < firstLive {
			count++
		}
	}
	return count
}

func (w *Windows[K, C]) oldestLive() (int, bool) {
	oldest, found := 0, false
	for position := range w.buckets {
		b := &w.buckets[position]
		if b.live && (!found || b.windowID < w.buckets[oldest].windowID) {
			oldest, found = position, true
		}
	}
	return oldest, found
}

func (w *Windows[K, C]) finalizeDue() {
	for _, position := range w.liveBucketsInOrder() {
		w.finalizeIfDue(position)
	}
}

func (w *Windows[K, C]) finalizeIfDue(position int) {
	if b := &w.buckets[position]; !b.final && b.windowID < w.batch.openFrom {
		w.emitOnTime(position)
	}
}

func (w *Windows[K, C]) clampToHorizon(id int64) int64 {
	return min(max(id, w.batch.firstLive), w.horizonEnd()-1)
}

func (w *Windows[K, C]) horizonEnd() int64 {
	return w.batch.firstLive + w.slotsPer
}

func (w *Windows[K, C]) liveBucketsInOrder() []int {
	w.order = w.order[:0]
	for position := range w.buckets {
		if w.buckets[position].live {
			w.order = insertByWindow(w.order, w.buckets, position)
		}
	}
	return w.order
}

func insertByWindow(order []int, buckets []bucket, position int) []int {
	order = append(order, position)
	for i := len(order) - 1; i > 0 && buckets[order[i-1]].windowID > buckets[position].windowID; i-- {
		order[i-1], order[i] = order[i], order[i-1]
	}
	return order
}

func (w *Windows[K, C]) mustBeInBatch() {
	if !w.batch.open {
		panic("stream: placement outside Begin/End")
	}
}
