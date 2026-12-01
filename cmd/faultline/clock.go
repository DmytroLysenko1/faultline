package main

import "time"

type wallClock interface {
	Now() time.Time
}
