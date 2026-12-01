package clock_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

func TestTheSystemClockReadsTheMachineTime(t *testing.T) {
	before := time.Now()
	got := clock.System{}.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Errorf("System.Now() = %v, want between %v and %v", got, before, after)
	}
}
