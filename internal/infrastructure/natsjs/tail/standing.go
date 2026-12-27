package tail

import "time"

type Standing struct {
	Doubt    error
	Position uint64
	seenAt   time.Time
	waiting  bool
	since    time.Time
}

func StandingAt(position uint64) *Standing {
	return &Standing{
		Position: position,
	}
}

func (s *Standing) After(reading *Reading, position uint64) *Standing {
	next := &Standing{
		Doubt:    reading.refutes(s.Position, position),
		Position: position,
		seenAt:   reading.TakenAt,
		waiting:  !reading.FinishedBy(position) && reading.Messages > 0,
		since:    reading.answeredAt(),
	}
	if next.waiting && s.stoodAt(position) {
		next.since = s.since
	}
	return next
}

func (s *Standing) stoodAt(position uint64) bool {
	return s.waiting && s.Position == position
}

func (s *Standing) stood(position uint64) time.Duration {
	if !s.stoodAt(position) {
		return 0
	}
	return max(s.seenAt.Sub(s.since), 0)
}
