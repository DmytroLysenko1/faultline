package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func (t *Traffic) emitSubject(key subjectKey, pane stream.Pane, cell *red.Cell) {
	stats := red.Summarize(t.arena, pane, cell, t.observed(pane.Window.Start))
	target := t.views.of(key)
	if pane.Kind == stream.PaneEarly {
		t.views.offerLive(target, stats)
		return
	}
	t.counters.Finals++
	t.views.offerFinal(target, stats)
}

func (t *Traffic) observed(windowStart time.Time) time.Duration {
	if !t.Continuity.covers(windowStart) {
		return 0
	}
	reached := t.watermark.MaxReceivedAt.Time.Sub(windowStart)
	return min(max(reached, t.limits.EarlyFirePeriod), t.limits.Windows.Size)
}
