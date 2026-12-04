package ctxtime

import (
	"context"
	"errors"
	"time"
)

var ErrStepAbandoned = errors.New("stop step abandoned at its budget")

func Remaining(ctx context.Context) (time.Duration, bool) {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return 0, false
	}
	return time.Until(deadline), true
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
