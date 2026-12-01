package feed

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	clockSkew  = 5 * time.Second
	pulseAfter = 10 * time.Second
	stallStep  = time.Minute
)

func TestFeedLagIsTheAgeOfTheLastStampedMessage(t *testing.T) {
	type args struct {
		stamped time.Time
		pending uint64
	}
	tests := []struct {
		name string
		args args
		want time.Duration
	}{
		{
			name: "a message stamped earlier is as old as the clock says",
			args: args{
				stamped: at(-clockSkew),
				pending: 1,
			},
			want: clockSkew,
		},
		{
			name: "a message stamped ahead of the clock has no lag",
			args: args{
				stamped: at(clockSkew),
				pending: 1,
			},
			want: 0,
		},
		{
			name: "a caught up feed has no lag",
			args: args{
				stamped: at(-clockSkew),
				pending: 0,
			},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stats := &counters{
				clock: clocktest.Fixed{
					At: at(0),
				},
			}
			stats.stamped.Store(tt.args.stamped.UnixNano())
			stats.pending.Store(tt.args.pending)

			if diff := cmp.Diff(tt.want, stats.snapshot().Lag); diff != "" {
				t.Errorf("lag mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheStallStartIsRecordedOnceUntilDeliveryResumes(t *testing.T) {
	manual := clocktest.NewManual(at(0))
	stats := &counters{
		clock: manual,
	}
	var got []time.Time

	stats.stalled(stallLeaseInvalid)
	manual.Advance(stallStep)
	stats.stalled(stallLeaseInvalid)
	got = append(got, stats.snapshot().DeadLetterStalled)
	stats.unstalled()
	got = append(got, stats.snapshot().DeadLetterStalled)
	manual.Advance(stallStep)
	stats.stalled(stallLeaseInvalid)
	got = append(got, stats.snapshot().DeadLetterStalled)

	want := []time.Time{at(0), {}, at(2 * stallStep)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("stall starts mismatch (-want +got):\n%s", diff)
	}
}

func TestTheIdlePulseAdvancesEventTimeByTheElapsedClock(t *testing.T) {
	type want struct {
		due bool
		now time.Time
	}
	tests := []struct {
		name string
		args time.Duration
		want want
	}{
		{
			name: "a pulse before the idle period is not due",
			args: pulseAfter - time.Nanosecond,
			want: want{
				due: false,
				now: at(pulseAfter - time.Nanosecond),
			},
		},
		{
			name: "a pulse exactly one idle period after the last is due",
			args: pulseAfter,
			want: want{
				due: true,
				now: at(pulseAfter),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manual := clocktest.NewManual(at(0))
			start := &Start{
				After: processing.Position{
					Sequence: checkpointed,
				},
				ReceivedAt: at(0),
			}
			quiet := newIdle(start, pulseAfter, manual)
			quiet.observed(false, 0)
			quiet.written()

			manual.Advance(tt.args)

			got := want{
				due: quiet.due(),
				now: quiet.now(),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("idle mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
