package otlp

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

var errStopAbandoned = errors.New("stop abandoned")

func TestHandlersInFlightRefuseEntryOnceClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inFlight := newHandlersInFlight()
		if !inFlight.enter() {
			t.Fatal("enter before close refused, want admitted")
		}
		inFlight.close()
		inFlight.close()
		if inFlight.enter() {
			t.Error("enter after close admitted, want refused")
		}
		inFlight.leave()
		if err := inFlight.wait(t.Context()); err != nil {
			t.Errorf("wait after the last handler left = %v, want nil", err)
		}
	})
}

func TestWaitForHandlersInFlightEndsWhenTheLastOneLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inFlight := newHandlersInFlight()
		inFlight.enter()
		inFlight.enter()
		inFlight.close()
		abandoned, abandon := context.WithCancelCause(t.Context())
		abandon(errStopAbandoned)
		if err := inFlight.wait(abandoned); !errors.Is(err, errStopAbandoned) {
			t.Fatalf("wait with two handlers in flight = %v, want the stop cause", err)
		}
		inFlight.leave()
		if err := inFlight.wait(abandoned); !errors.Is(err, errStopAbandoned) {
			t.Fatalf("wait with one handler in flight = %v, want the stop cause", err)
		}
		inFlight.leave()
		if err := inFlight.wait(t.Context()); err != nil {
			t.Errorf("wait after both handlers left = %v, want nil", err)
		}
	})
}

func TestHandlersInFlightStayOpenUntilClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inFlight := newHandlersInFlight()
		inFlight.enter()
		inFlight.leave()
		abandoned, abandon := context.WithCancelCause(t.Context())
		abandon(errStopAbandoned)
		if err := inFlight.wait(abandoned); !errors.Is(err, errStopAbandoned) {
			t.Fatalf("wait before close = %v, want the stop cause", err)
		}
		inFlight.close()
		if err := inFlight.wait(t.Context()); err != nil {
			t.Errorf("wait after close with nothing in flight = %v, want nil", err)
		}
		inFlight.close()
		if err := inFlight.wait(t.Context()); err != nil {
			t.Errorf("wait after a second close = %v, want nil", err)
		}
	})
}
