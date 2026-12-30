package ctxtime

import (
	"context"
	"errors"
	"time"
)

var ErrStepAbandoned = errors.New("stop step abandoned at its budget")

type clock interface {
	Now() time.Time
}

func Remaining(ctx context.Context, clock clock) (time.Duration, bool) {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return 0, false
	}
	return deadline.Sub(clock.Now()), true
}

type Waiter interface {
	Wait(ctx context.Context, name string) (bool, error)
}

func AwaitExited(ctx context.Context, waiter Waiter, name string) (bool, error) {
	exited, err := waiter.Wait(ctx, name)
	return exited, Exited(exited, err)
}

func AwaitExit(ctx context.Context, waiter Waiter, name string) error {
	_, err := AwaitExited(ctx, waiter, name)
	return err
}

func FinishedWithin(ctx context.Context, run func() error) (bool, error) {
	finished := make(chan error, 1)
	go func() {
		finished <- run()
	}()
	select {
	case err := <-finished:
		return true, err
	case <-ctx.Done():
		return finishedAtTheEnd(ctx, finished)
	}
}

func finishedAtTheEnd(ctx context.Context, finished <-chan error) (bool, error) {
	select {
	case err := <-finished:
		return true, err
	default:
		return false, ctx.Err()
	}
}

func Exited(exited bool, err error) error {
	if !exited {
		return ErrStepAbandoned
	}
	return err
}

func Detached(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	detached, cancelDetached := context.WithTimeout(context.WithoutCancel(ctx), budget)
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return detached, cancelDetached
	}
	capped, cancelCapped := context.WithDeadline(detached, deadline)
	return capped, func() {
		cancelCapped()
		cancelDetached()
	}
}
