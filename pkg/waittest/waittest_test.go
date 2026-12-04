package waittest_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	settleAfter = 3 * time.Second
	giveUpAfter = time.Second
	askEvery    = 50 * time.Millisecond
	askedFor    = 120 * time.Millisecond
	loggedLine  = "level=ERROR msg=start.failed"
)

var errNotYet = errors.New("the stream has no leader yet")

type fatalTB struct {
	testing.TB
	report string
}

func (f *fatalTB) Helper() {}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.report = fmt.Sprintf(format, args...)
	panic(f)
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
		recorder := &fatalTB{
			TB: t,
		}
		stopped := failWithin(recorder, func() error {
			return errNotYet
		})

		difftest.Assert(t, "failure and waited", []any{
			"the leader not reached within 1s: the stream has no leader yet",
			giveUpAfter,
			true,
		}, []any{
			recorder.report,
			time.Since(start),
			stopped == recorder,
		})
	})
}

func TestEventuallyLoggedFailsAtTheDeadlineWithTheLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		recorder := &fatalTB{
			TB: t,
		}
		stopped := failLogged(recorder)

		difftest.Assert(t, "failure and waited", []any{
			"all serving not reached within 20s: condition still false, logs:\n" + loggedLine,
			waittest.Within,
			true,
		}, []any{
			recorder.report,
			time.Since(start),
			stopped == recorder,
		})
	})
}

func failLogged(recorder *fatalTB) (stopped any) {
	defer func() {
		stopped = recover()
	}()
	var logs strings.Builder
	logs.WriteString(loggedLine)
	waittest.EventuallyLogged(recorder, "all serving", func() bool {
		return false
	}, &logs)
	return nil
}

func failWithin(recorder *fatalTB, check func() error) (stopped any) {
	defer func() {
		stopped = recover()
	}()
	waittest.Settle(recorder, "the leader", giveUpAfter, check)
	return nil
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
			recorder := &fatalTB{
				TB: t,
			}
			checks := 0
			stopped := settleEvery(recorder, tt.args, func() error {
				checks++
				return nil
			})

			difftest.Assert(t, "failure, no check, stopped", []any{tt.want, 0, true}, []any{
				recorder.report,
				checks,
				stopped == recorder,
			})
		})
	}
}

func settleEvery(recorder *fatalTB, poll time.Duration, check func() error) (stopped any) {
	defer func() {
		stopped = recover()
	}()
	waittest.SettleEvery(recorder, "the leader", giveUpAfter, poll, check)
	return nil
}
