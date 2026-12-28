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
	if t.overdue(at) <= furthestLate {
		until = windows.WindowOf(arrival).End
	}
	t.incomplete.Incomplete(t.book.nodes[subject.Subject], Lateness{
		Window: lost,
		Until:  until,
		By:     arrival.Sub(at),
	})
}

func (t *Traffic) overdue(at time.Time) time.Duration {
	return t.oldestAccepted().Sub(at)
}

func (t *Traffic) oldestAccepted() time.Time {
	return t.watermark.Current.Time.Add(-t.limits.Windows.AllowedLateness)
}
