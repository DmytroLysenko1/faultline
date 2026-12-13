package otlp

import (
	"testing"
	"testing/synctest"
	"time"
)

const watchdogLimit = time.Millisecond

func TestWatchdogStopWaitsForTheCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		dog := armWatchdog(watchdogLimit, func() {
			close(entered)
			<-release
		})
		<-entered
		stopped := make(chan bool, 1)
		go func() {
			stopped <- dog.stop()
		}()
		synctest.Wait()
		select {
		case fired := <-stopped:
			t.Fatalf("stop() returned %t while the callback was still running", fired)
		default:
		}
		close(release)
		if fired := <-stopped; !fired {
			t.Errorf("stop() after the callback ran = false, want true")
		}
	})
}

func TestWatchdogStoppedInTimeNeverFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		dog := armWatchdog(watchdogLimit, func() {
			calls++
		})
		fired := dog.stop()
		<-time.After(2 * watchdogLimit)
		if fired || calls != 0 {
			t.Errorf("stop() before the limit = %t with %d callbacks, want false with 0", fired, calls)
		}
	})
}
