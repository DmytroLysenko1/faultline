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
	return m.Reading.Within(mark, ActiveFor) || m.Pauses.holdActive(m.Reading, mark)
}

func (m Moment) Visible(mark Reading) bool {
	return m.Reading.Within(mark, VisibleFor) || m.Pauses.holdVisible(m.Reading, mark)
}

func (m Moment) Settled(doubt Reading) bool {
	return !m.Reading.Within(max(m.Pauses.ResumedAt, doubt), ActiveFor)
}

func (p *Pauses) holdActive(now, mark Reading) bool {
	return p.PreviousAt <= mark && p.hold(now, mark, p.StoppedAt, ActiveFor)
}

func (p *Pauses) holdVisible(now, mark Reading) bool {
	return p.hold(now, mark, p.VisibleChain, VisibleFor)
}

func (p *Pauses) hold(now, mark, begun Reading, window time.Duration) bool {
	return now.Within(p.ResumedAt, window) && (begun <= mark || begun.Within(mark, window))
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
	if restored.PreviousAt > restored.StoppedAt {
		r.Fail("a pause begins before the last resume")
	}
	return restored
}
