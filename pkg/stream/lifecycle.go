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
	w.batch = w.batchAt(w.monotonicMark(mark))
	w.batch.open = true
	w.batch.anchorID = w.clampToHorizon(w.cfg.windowID(anchor))
	w.closeWindows()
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

func (w *Windows[K, C]) closeWindows() {
	ordered := w.liveBucketsInOrder()
	for _, position := range ordered {
		w.finalizeIfDue(position)
	}
	for _, position := range ordered {
		if w.buckets[position].windowID < w.batch.firstLive {
			w.retire(position)
		}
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
