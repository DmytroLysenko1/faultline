package a

import (
	"testing"
	"time"
)

func TestWaits(t *testing.T) {
	timer := time.NewTimer(time.Millisecond)
	<-timer.C
}
