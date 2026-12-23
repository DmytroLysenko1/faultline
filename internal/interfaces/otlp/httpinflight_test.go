package otlp

import (
	"testing"
	"testing/synctest"
)

func drainOf(inFlight *handlersInFlight) <-chan struct{} {
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		inFlight.wait()
	}()
	return drained
}

func closedNow(signal <-chan struct{}) bool {
	synctest.Wait()
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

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
		inFlight.wait()
	})
}

func TestWaitForHandlersInFlightEndsWhenTheLastOneLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inFlight := newHandlersInFlight()
		inFlight.enter()
		inFlight.enter()
		inFlight.close()
		drained := drainOf(inFlight)
		if closedNow(drained) {
			t.Error("the wait ended with two handlers in flight")
		}
		inFlight.leave()
		if closedNow(drained) {
			t.Error("the wait ended with one handler in flight")
		}
		inFlight.leave()
		<-drained
	})
}

func TestHandlersInFlightStayOpenUntilClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inFlight := newHandlersInFlight()
		inFlight.enter()
		inFlight.leave()
		drained := drainOf(inFlight)
		if closedNow(drained) {
			t.Error("the wait ended before close")
		}
		inFlight.close()
		<-drained
		inFlight.close()
		inFlight.wait()
	})
}
