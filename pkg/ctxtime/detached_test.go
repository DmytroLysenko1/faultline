package ctxtime_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const detachBudget = 5 * time.Second

type detachArgs struct {
	callerTimeout time.Duration
	callerGone    bool
}

type detached struct {
	Left    time.Duration
	Bounded bool
	Live    bool
}

func TestADetachedStepOutlivesItsCallerWithinTheEarlierOfBudgetAndDeadline(t *testing.T) {
	tests := []struct {
		name string
		args detachArgs
		want detached
	}{
		{
			name: "a caller without a deadline gives the whole budget",
			args: detachArgs{},
			want: detached{
				Left:    detachBudget,
				Bounded: true,
				Live:    true,
			},
		},
		{
			name: "a caller deadline sooner than the budget is kept",
			args: detachArgs{
				callerTimeout: time.Second,
			},
			want: detached{
				Left:    time.Second,
				Bounded: true,
				Live:    true,
			},
		},
		{
			name: "a caller deadline later than the budget is cut to the budget",
			args: detachArgs{
				callerTimeout: time.Hour,
			},
			want: detached{
				Left:    detachBudget,
				Bounded: true,
				Live:    true,
			},
		},
		{
			name: "a cancelled caller still leaves the step its budget",
			args: detachArgs{
				callerTimeout: time.Hour,
				callerGone:    true,
			},
			want: detached{
				Left:    detachBudget,
				Bounded: true,
				Live:    true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := detachFrom(t.Context(), tt.args)
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestADetachedStepEndsAtItsBudgetAndOnItsCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		atBudget, cancelAtBudget := ctxtime.Detached(t.Context(), detachBudget)
		defer cancelAtBudget()
		started := time.Now()
		<-atBudget.Done()
		difftest.Assert(t, "ended after", detachBudget, time.Since(started))
		callerCtx, cancelCaller := context.WithTimeout(t.Context(), time.Hour)
		defer cancelCaller()
		cancelled, cancel := ctxtime.Detached(callerCtx, detachBudget)
		cancel()
		if err := cancelled.Err(); err == nil {
			t.Fatal("detached step still live after its cancel")
		}
	})
}

func detachFrom(ctx context.Context, given detachArgs) detached {
	if given.callerTimeout > 0 {
		caller, cancelCaller := context.WithTimeout(ctx, given.callerTimeout)
		defer cancelCaller()
		ctx = caller
	}
	if given.callerGone {
		caller, cancelCaller := context.WithCancel(ctx)
		cancelCaller()
		ctx = caller
	}
	step, cancel := ctxtime.Detached(ctx, detachBudget)
	defer cancel()
	left, bounded := ctxtime.Remaining(step, wallclock.System{})
	return detached{
		Left:    left,
		Bounded: bounded,
		Live:    step.Err() == nil,
	}
}
