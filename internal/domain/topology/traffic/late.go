package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const furthestLate = 10 * time.Minute

type Lateness struct {
	Window stream.Window
	Until  time.Time
	By     time.Duration
}

type incompleteSink interface {
	Incomplete(service resource.ServiceRef, late Lateness)
}

func (t *Traffic) recordLate(subject subjectKey, at time.Time) {
	if subject.Kind != SubjectNode {
		return
	}
	windows, arrival := t.limits.Windows, t.watermark.MaxReceivedAt.Time
	lost := windows.WindowOf(at)
	until := lost.End
	if overdue := t.watermark.Current.Time.Add(-windows.AllowedLateness).Sub(at); overdue <= furthestLate {
		until = windows.WindowOf(arrival).End
	}
	t.incomplete.Incomplete(t.book.nodes[subject.Subject], Lateness{
		Window: lost,
		Until:  until,
		By:     arrival.Sub(at),
	})
}
