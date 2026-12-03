package natsjs

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
)

const (
	shortPeriod = 20 * time.Second
	longStreak  = 64
)

func linkWithStreak(streak uint64) *Link {
	link := &Link{}
	link.UnresolvedStreak.Store(streak)
	return link
}

func AlwaysConnected(*Link) bool {
	return true
}

func NoJitter(delay time.Duration) time.Duration {
	return delay
}

func TestTheRetryDelayDoublesUpToTheMinuteAndThePeriod(t *testing.T) {
	type args struct {
		streak uint64
		period time.Duration
	}
	tests := []struct {
		name    string
		args    args
		want    time.Duration
		wantErr error
	}{
		{
			name: "the first miss waits the first delay",
			args: args{
				streak: 1,
				period: ProbePeriod,
			},
			want: RetryFirst,
		},
		{
			name: "the fourth miss waits eight first delays",
			args: args{
				streak: 4,
				period: ProbePeriod,
			},
			want: 40 * time.Second,
		},
		{
			name: "the fifth miss stops at the minute",
			args: args{
				streak: 5,
				period: ProbePeriod,
			},
			want: RetryMax,
		},
		{
			name: "a streak far past the cap does not overflow the shift",
			args: args{
				streak: longStreak,
				period: ProbePeriod,
			},
			want: RetryMax,
		},
		{
			name: "a period below the minute caps the delay",
			args: args{
				streak: 5,
				period: shortPeriod,
			},
			want: shortPeriod,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			guard := &WriteGuard{
				Period:     tt.args.period,
				RetryFirst: RetryFirst,
			}

			got := guard.delayOf(linkWithStreak(tt.args.streak), 0)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("delay (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnArmedRetryIsDroppedOnceNoLinkIsDue(t *testing.T) {
	guard := &WriteGuard{
		Period:     ProbePeriod,
		RetryFirst: RetryFirst,
		Connected:  AlwaysConnected,
		Jitter:     NoJitter,
	}
	armed := make(chan time.Time)

	retry := guard.arm(armed, []*Link{linkWithStreak(0)})

	if retry != nil {
		t.Errorf("arm kept a retry with no link due")
	}
}

func TestTheRetryWaitsForTheLongestDueDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guard := &WriteGuard{
			Period:     ProbePeriod,
			RetryFirst: RetryFirst,
			Connected:  AlwaysConnected,
			Jitter:     NoJitter,
		}
		start := time.Now()

		<-guard.arm(nil, []*Link{
			linkWithStreak(1),
			linkWithStreak(3),
		})

		if diff := cmp.Diff(20*time.Second, time.Since(start)); diff != "" {
			t.Errorf("retry fired after (-want +got):\n%s", diff)
		}
	})
}
