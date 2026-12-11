package streamwait

import "time"

type timeSource interface {
	Now() time.Time
}

func Remaining(clock timeSource, deadline time.Time) time.Duration {
	return deadline.Sub(clock.Now())
}
