package natsunit

import (
	"time"

	"example.com/faultline/rolestack"
)

type Unit struct {
	Clock rolestack.Clock
}

func (u *Unit) Opened() time.Time {
	return u.Clock.Now()
}
