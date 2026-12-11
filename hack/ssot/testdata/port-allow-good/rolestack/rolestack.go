package rolestack

import "time"

type Clock interface {
	Now() time.Time
}

type Stack struct {
	Clock Clock
}

func (s *Stack) Started() time.Time {
	return s.Clock.Now()
}
