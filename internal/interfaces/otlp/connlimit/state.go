package connlimit

import "time"

const (
	visitCountBits = 8
	MaxOpenVisits  = 1<<visitCountBits - 1

	openVisit connState = 1
	idleShift           = visitCountBits
	idleUnit            = time.Millisecond
)

type connState uint64

func (s connState) open() uint64 {
	return uint64(s) & MaxOpenVisits
}

func (s connState) shielded() bool {
	return s.open() > 0
}

func (s connState) idleSince() time.Duration {
	return time.Duration(s>>idleShift) * idleUnit
}

func (s connState) withIdleSince(sinceEpoch time.Duration) connState {
	return s&MaxOpenVisits | connState(max(0, sinceEpoch/idleUnit))<<idleShift
}
