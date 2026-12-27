package tail

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
)

type Progress struct {
	ReadThrough     uint64
	ReadStamp       time.Time
	FinishedThrough uint64
	WaitingSince    time.Time
}

func (s *Standing) Lag(now time.Time, reading *Reading, progress *Progress) selfalert.Measure {
	if !reading.Fresh(now) {
		return selfalert.AtLeast(0)
	}
	if s.Doubt != nil {
		return reading.lastingSince(progress.WaitingSince)
	}
	if !progress.WaitingSince.IsZero() {
		return reading.behind(now, progress.WaitingSince)
	}
	return s.untilTail(now, reading, progress)
}

func (s *Standing) untilTail(now time.Time, reading *Reading, progress *Progress) selfalert.Measure {
	if reading.FinishedBy(progress.FinishedThrough) {
		return selfalert.Within(0, reading.Age(now))
	}
	if progress.FinishedThrough+1 == reading.Last {
		return reading.behind(now, reading.LastTime)
	}
	return selfalert.Within(s.stood(progress.FinishedThrough), reading.RecordAge(now, progress.ReadStamp))
}

func (r *Reading) behind(now, stamp time.Time) selfalert.Measure {
	return selfalert.Within(r.waitedSince(stamp), r.RecordAge(now, stamp))
}
