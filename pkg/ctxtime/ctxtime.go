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
