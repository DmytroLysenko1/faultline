package waittest_test

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	settleAfter = 3 * time.Second
	giveUpAfter = time.Second
	askEvery    = 50 * time.Millisecond
	askedFor    = 120 * time.Millisecond
	loggedLine  = "level=ERROR msg=start.failed"
)

var errNotYet = errors.New("the stream has no leader yet")

func TestTheDefaultBoundsAreTheDesignedOnes(t *testing.T) {
	difftest.Assert(t, "wait and poll", []time.Duration{20 * time.Second, 10 * time.Millisecond},
		[]time.Duration{waittest.Within, waittest.Poll})
}

func TestEventuallyReturnsAtTheFirstPollAfterTheConditionHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		waittest.Eventually(t, "the flag", func() bool {
			return time.Since(start) >= settleAfter
		})

		difftest.Assert(t, "waited", settleAfter, time.Since(start))
	})
}

func TestEventuallyEveryAsksOncePerItsOwnPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		asks := 0
		waittest.EventuallyEvery(t, "the answer", time.Second, askEvery, func() bool {
			asks++
			return time.Since(start) >= askedFor
		})

		difftest.Assert(t, "asks and waited", []any{4, 150 * time.Millisecond}, []any{asks, time.Since(start)})
	})
}

func TestSettleFailsAtTheDeadlineNamingTheLastError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		recorder := &waittest.FatalRecorder{
			TB: t,
		}
		stopped := failWithin(recorder, func() error {
			return errNotYet
		})

		difftest.Assert(t, "failure and waited", []any{
			"the leader not reached within 1s: the stream has no leader yet",
			time.Second,
			true,
		}, []any{
			recorder.Failure,
			time.Since(start),
			stopped,
		})
	})
}

func TestEventuallyLoggedFailsAtTheDeadlineWithTheLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		recorder := &waittest.FatalRecorder{
			TB: t,
		}
		stopped := failLogged(recorder)

		difftest.Assert(t, "failure and waited", []any{
			"all serving not reached within 20s: condition still false, logs:\n" + loggedLine,
			waittest.Within,
			true,
		}, []any{
			recorder.Failure,
			time.Since(start),
			stopped,
		})
	})
}

func failLogged(recorder *waittest.FatalRecorder) bool {
	var logs strings.Builder
	logs.WriteString(loggedLine)
	return recorder.Stopped(func() {
		waittest.EventuallyLogged(recorder, "all serving", func() bool {
			return false
		}, &logs)
	})
}

func failWithin(recorder *waittest.FatalRecorder, check func() error) bool {
	return recorder.Stopped(func() {
		waittest.Settle(recorder, "the leader", giveUpAfter, check)
	})
}

func TestAPollThatIsNotPositiveFailsBeforeAnyCheck(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want string
	}{
		{
			name: "a zero poll",
			args: 0,
			want: "the leader polled every 0s, want a positive poll",
		},
		{
			name: "a negative poll",
			args: -time.Millisecond,
			want: "the leader polled every -1ms, want a positive poll",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &waittest.FatalRecorder{
				TB: t,
			}
			checks := 0
			stopped := settleEvery(recorder, tt.args, func() error {
				checks++
				return nil
			})

			difftest.Assert(t, "failure, no check, stopped", []any{tt.want, 0, true}, []any{
				recorder.Failure,
				checks,
				stopped,
			})
		})
	}
}

func settleEvery(recorder *waittest.FatalRecorder, poll time.Duration, check func() error) bool {
	return recorder.Stopped(func() {
		waittest.SettleEvery(recorder, "the leader", giveUpAfter, poll, check)
	})
}
