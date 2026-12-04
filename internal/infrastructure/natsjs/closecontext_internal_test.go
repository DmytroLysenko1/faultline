package natsjs

import (
	"context"
	"testing"
	"time"
)

const (
	soonerThanTheBudget = CloseBudget / 5
	laterThanTheBudget  = time.Hour
)

func TestCloseKeepsTheEarlierOfItsBudgetAndTheCallersDeadline(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want time.Duration
	}{
		{
			name: "a caller deadline sooner than the budget is kept",
			args: soonerThanTheBudget,
			want: soonerThanTheBudget,
		},
		{
			name: "a caller deadline later than the budget is cut to the budget",
			args: laterThanTheBudget,
			want: CloseBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			started := time.Now()
			parent, cancelParent := context.WithTimeout(t.Context(), tt.args)
			defer cancelParent()

			bounded, cancel := closeContext(parent)
			defer cancel()

			assertDeadlineWithin(t, bounded, started, tt.want)
		})
	}
}

func TestCloseWithoutACallerDeadlineGetsTheBudget(t *testing.T) {
	started := time.Now()

	bounded, cancel := closeContext(t.Context())
	defer cancel()

	assertDeadlineWithin(t, bounded, started, CloseBudget)
}

func TestCloseByACancelledCallerStillGetsItsBudget(t *testing.T) {
	parent, cancelParent := context.WithTimeout(t.Context(), laterThanTheBudget)
	cancelParent()

	bounded, cancel := closeContext(parent)
	defer cancel()

	if err := bounded.Err(); err != nil {
		t.Fatalf("close context = %v after the caller cancelled, want it live", err)
	}
}

func TestCloseReleasesItsContext(t *testing.T) {
	parent, cancelParent := context.WithTimeout(t.Context(), soonerThanTheBudget)
	defer cancelParent()

	bounded, cancel := closeContext(parent)
	cancel()

	if err := bounded.Err(); err == nil {
		t.Fatal("close context still live after its cancel")
	}
}

func assertDeadlineWithin(t *testing.T, bounded context.Context, started time.Time, want time.Duration) {
	t.Helper()
	deadline, ok := bounded.Deadline()
	if !ok {
		t.Fatal("close context has no deadline")
	}
	finished := time.Now()
	if deadline.Before(started.Add(want)) || deadline.After(finished.Add(want)) {
		t.Errorf("close deadline %s after the call, want %s", deadline.Sub(started), want)
	}
}
