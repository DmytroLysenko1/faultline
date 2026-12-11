package natsunit

import "time"

type timeSource interface {
	Now() time.Time
}

type Unit struct {
	Clock timeSource
}

func (u *Unit) Opened() time.Time {
	return u.Clock.Now()
}
