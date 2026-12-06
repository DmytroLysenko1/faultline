package ctxtime_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

type args struct {
	timeout time.Duration
	elapsed time.Duration
}

type want struct {
	Left    time.Duration
	Bounded bool
}

func TestRemainingIsWhatIsLeftOfTheDeadlineOnTheRuntimeClock(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a context without a deadline has no bound",
			args: args{},
			want: want{},
		},
		{
			name: "a fresh deadline leaves its whole timeout",
			args: args{
				timeout: 2 * time.Second,
			},
			want: want{
				Left:    2 * time.Second,
				Bounded: true,
			},
		},
		{
			name: "time spent is taken off the deadline",
			args: args{
				timeout: 2 * time.Second,
				elapsed: 1500 * time.Millisecond,
			},
			want: want{
				Left:    500 * time.Millisecond,
				Bounded: true,
			},
		},
		{
			name: "a passed deadline leaves a negative remainder",
			args: args{
				timeout: 2 * time.Second,
				elapsed: 3 * time.Second,
			},
			want: want{
				Left:    -time.Second,
				Bounded: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := remainingAfter(t.Context(), tt.args)
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func remainingAfter(ctx context.Context, given args) want {
	if given.timeout > 0 {
		bounded, cancel := context.WithTimeout(ctx, given.timeout)
		defer cancel()
		ctx = bounded
	}
	time.Sleep(given.elapsed)
	left, bounded := ctxtime.Remaining(ctx, time.Now())
	return want{
		Left:    left,
		Bounded: bounded,
	}
}
