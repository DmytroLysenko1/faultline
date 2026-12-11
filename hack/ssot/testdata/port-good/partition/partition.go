package partition

import "time"

type timeSource interface {
	Now() time.Time
}

type Assigner struct {
	clock   timeSource
	settled time.Duration
}

func NewAssigner(clock timeSource, settled time.Duration) *Assigner {
	return &Assigner{clock: clock, settled: settled}
}

func (a *Assigner) SettledBy(start time.Time) bool {
	return a.clock.Now().Sub(start) >= a.settled
}
