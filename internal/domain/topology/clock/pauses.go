package clock

import (
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	ActiveFor  = 5 * time.Minute
	VisibleFor = 24 * time.Hour
)

type Pauses struct {
	ResumedAt    Reading
	PreviousAt   Reading
	StoppedAt    Reading
	VisibleChain Reading
}

type Moment struct {
	Reading Reading
	Pauses  Pauses
}

func (p *Pauses) resumed(stoppedAt, at Reading) {
	if at == p.ResumedAt {
		return
	}
	if !stoppedAt.Within(p.ResumedAt, VisibleFor) {
		p.VisibleChain = stoppedAt
	}
	p.PreviousAt, p.ResumedAt, p.StoppedAt = p.ResumedAt, at, stoppedAt
}

func (m Moment) Active(mark Reading) bool {
	return m.Reading.Within(mark, ActiveFor) ||
		m.Pauses.PreviousAt <= mark &&
			m.heldByPauses(mark, m.Pauses.StoppedAt, ActiveFor)
}

func (m Moment) Visible(mark Reading) bool {
	return m.Reading.Within(mark, VisibleFor) || m.heldByPauses(mark, m.Pauses.VisibleChain, VisibleFor)
}

func (m Moment) heldByPauses(mark, begun Reading, window time.Duration) bool {
	return m.Reading.Within(m.Pauses.ResumedAt, window) && (begun <= mark || begun.Within(mark, window))
}

func (p *Pauses) writeCheckpoint(w *checkpoint.Writer) {
	p.ResumedAt.WriteCheckpoint(w)
	p.PreviousAt.WriteCheckpoint(w)
	p.StoppedAt.WriteCheckpoint(w)
	p.VisibleChain.WriteCheckpoint(w)
}

func readPauses(r *checkpoint.Reader, latest Reading) Pauses {
	var restored Pauses
	restored.ResumedAt = ReadReading(r, latest)
	restored.PreviousAt = ReadReading(r, restored.ResumedAt)
	restored.StoppedAt = ReadReading(r, restored.ResumedAt)
	restored.VisibleChain = ReadReading(r, restored.StoppedAt)
	return restored
}
