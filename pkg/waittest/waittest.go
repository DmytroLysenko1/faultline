package waittest

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

const (
	Within = 20 * time.Second
	Poll   = 10 * time.Millisecond
)

var errNotReached = errors.New("condition still false")

func Eventually(tb testing.TB, what string, done func() bool) {
	tb.Helper()
	EventuallyWithin(tb, what, Within, done)
}

func EventuallyLogged(tb testing.TB, what string, done func() bool, logs fmt.Stringer) {
	tb.Helper()
	Settle(tb, what, Within, func() error {
		if done() {
			return nil
		}
		return fmt.Errorf("%w, logs:\n%s", errNotReached, logs)
	})
}

func EventuallyWithin(tb testing.TB, what string, within time.Duration, done func() bool) {
	tb.Helper()
	EventuallyEvery(tb, what, within, Poll, done)
}

func EventuallyEvery(tb testing.TB, what string, within, poll time.Duration, done func() bool) {
	tb.Helper()
	SettleEvery(tb, what, within, poll, func() error {
		if done() {
			return nil
		}
		return errNotReached
	})
}

func Settle(tb testing.TB, what string, within time.Duration, check func() error) {
	tb.Helper()
	SettleEvery(tb, what, within, Poll, check)
}

func SettleEvery(tb testing.TB, what string, within, poll time.Duration, check func() error) {
	tb.Helper()
	requirePositivePoll(tb, what, poll)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	deadline := time.NewTimer(within)
	defer deadline.Stop()
	for {
		err := check()
		if err == nil {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			tb.Fatalf("%s not reached within %v: %v", what, within, err)
		}
	}
}

func requirePositivePoll(tb testing.TB, what string, poll time.Duration) {
	tb.Helper()
	if poll <= 0 {
		tb.Fatalf("%s polled every %v, want a positive poll", what, poll)
	}
}
