package otlp

import (
	"net/http"
	"net/http/httptest"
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

func recoveredFrom(act func()) (recovered any) {
	defer func() {
		recovered = recover()
	}()
	act()
	return nil
}

func TestAPanicUnderAWatchdogDisarmsIt(t *testing.T) {
	tests := []struct {
		name string
		act  func(t *testing.T, fired func())
	}{
		{
			name: "while a refused body is drained",
			act: func(t *testing.T, fired func()) {
				exchange, recorder := refusedExchange(t, panickingReader{})
				body := bodyOf(bodySource{
					writer:   recorder,
					request:  exchange.request,
					encoding: identityEncoding,
					events:   exchange.events,
					abort:    fired,
				})
				if err := body.discard(); err != nil {
					t.Errorf("discard returned %v, want a panic", err)
				}
			},
		},
		{
			name: "while an answer is written",
			act: func(t *testing.T, fired func()) {
				exchange, recorder := refusedExchange(t, http.NoBody)
				exchange.writer = panickingStatusWriter{
					ResponseRecorder: recorder,
					cut:              fired,
				}
				exchange.respond(t.Context(), http.StatusOK, nil, nil)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				recovered := recoveredFrom(func() {
					test.act(t, func() {
						calls++
					})
				})
				synctest.Sleep(2 * SlotHoldLimit)
				if recovered == nil || calls != 0 {
					t.Errorf("recovered %v with %d later callbacks, want a panic and none", recovered, calls)
				}
			})
		})
	}
}

type panickingStatusWriter struct {
	*httptest.ResponseRecorder

	cut func()
}

func (panickingStatusWriter) WriteHeader(int) {
	panic(panicSecret)
}

func (w panickingStatusWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		w.cut()
	}
	return nil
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
