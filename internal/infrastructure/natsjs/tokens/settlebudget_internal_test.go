package tokens

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

type answeredAfter struct {
	start   time.Time
	answers time.Duration
}

func (a *answeredAfter) try(context.Context, bool) (next, bool, error) {
	if time.Since(a.start) < a.answers {
		return next{
			move: moveRetry,
		}, false, errors.New("put dropped")
	}
	return next{
		move: moveDone,
	}, true, nil
}

func TestAWriteWithoutADeadlineSettlesWithinTheSettleBudgetNotTheSetupOne(t *testing.T) {
	type want struct {
		Stored    bool
		PastSetup bool
		InSettle  bool
	}
	tests := []struct {
		name    string
		args    time.Duration
		want    want
		wantErr error
	}{
		{
			name: "puts dropped for the whole setup budget",
			args: setupBudget,
			want: want{
				Stored:    true,
				PastSetup: true,
				InSettle:  true,
			},
		},
		{
			name: "puts dropped past the settle budget",
			args: settleTime + time.Second,
			want: want{
				PastSetup: true,
				InSettle:  true,
			},
			wantErr: tokenadmin.ErrStoreUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				write := &answeredAfter{
					start:   start,
					answers: tt.args,
				}
				ctx, cancel := bounded(t.Context())
				defer cancel()

				err := untilSettled(ctx, wallclock.System{}, write.try)

				took := time.Since(start)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("untilSettled = %v, want %v", err, tt.wantErr)
				}
				difftest.Assert(t, "stored, past the setup budget, within the settle budget", tt.want, want{
					Stored:    err == nil,
					PastSetup: took >= setupBudget,
					InSettle:  took <= settleTime,
				})
			})
		})
	}
}
