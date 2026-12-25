package clock_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
)

func TestStopwatchNeverGoesBack(t *testing.T) {
	type tick struct {
		Elapsed time.Duration
		Now     time.Time
	}
	tests := []struct {
		Name string
		Args []time.Duration
		Want []tick
	}{
		{
			Name: "first reading is the epoch",
			Args: []time.Duration{
				0,
			},
			Want: []tick{
				{
					Elapsed: 0,
					Now:     telemetrytest.Epoch(),
				},
			},
		},
		{
			Name: "time moves forward",
			Args: []time.Duration{
				0,
				time.Second,
				3 * time.Second,
			},
			Want: []tick{
				{
					Elapsed: 0,
					Now:     telemetrytest.Epoch(),
				},
				{
					Elapsed: time.Second,
					Now:     telemetrytest.Epoch().Add(time.Second),
				},
				{
					Elapsed: 3 * time.Second,
					Now:     telemetrytest.Epoch().Add(3 * time.Second),
				},
			},
		},
		{
			Name: "a reading from the past keeps the latest moment",
			Args: []time.Duration{
				0,
				5 * time.Second,
				2 * time.Second,
				-time.Second,
			},
			Want: []tick{
				{
					Elapsed: 0,
					Now:     telemetrytest.Epoch(),
				},
				{
					Elapsed: 5 * time.Second,
					Now:     telemetrytest.Epoch().Add(5 * time.Second),
				},
				{
					Elapsed: 5 * time.Second,
					Now:     telemetrytest.Epoch().Add(5 * time.Second),
				},
				{
					Elapsed: 5 * time.Second,
					Now:     telemetrytest.Epoch().Add(5 * time.Second),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			var stopwatch clock.Stopwatch
			got := make([]tick, 0, len(tt.Args))
			for _, offset := range tt.Args {
				elapsed := stopwatch.Advance(telemetrytest.Epoch().Add(offset))
				got = append(got, tick{
					Elapsed: elapsed,
					Now:     stopwatch.Now(),
				})
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("clock mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheClockWaitsForABatchAStepAfterTheFurthestBehind(t *testing.T) {
	tests := []struct {
		name     string
		every    time.Duration
		setBacks []time.Duration
		want     time.Duration
	}{
		{
			name:  "a batch every 5 s",
			every: 5 * time.Second,
			want:  35 * time.Second,
		},
		{
			name:  "a batch every 20 s",
			every: 20 * time.Second,
			want:  40 * time.Second,
		},
		{
			name:  "a batch every 34 s",
			every: 34 * time.Second,
			want:  68 * time.Second,
		},
		{
			name:  "set back again after 30 s",
			every: 5 * time.Second,
			setBacks: []time.Duration{
				30 * time.Second,
			},
			want: 65 * time.Second,
		},
		{
			name:  "set back again after 30 s and 60 s",
			every: 5 * time.Second,
			setBacks: []time.Duration{
				30 * time.Second,
				60 * time.Second,
			},
			want: 95 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var arrivals clock.Stopwatch
			ahead, behind := telemetrytest.Epoch().Add(2*time.Hour), telemetrytest.Epoch().Add(time.Hour)
			arrivals.Advance(telemetrytest.Epoch())
			arrivals.Advance(ahead)
			arrivals.Advance(behind)
			waited := time.Duration(0)
			for arrivals.Now().Equal(ahead) && waited < time.Hour {
				waited += tt.every
				if slices.Contains(tt.setBacks, waited) {
					behind = behind.Add(-time.Minute)
				}
				arrivals.Advance(behind.Add(waited))
			}
			if waited != tt.want {
				t.Errorf("the clock follows the data %v after the first batch behind, want %v", waited, tt.want)
			}
			if got, want := arrivals.Now(), behind.Add(waited); !got.Equal(want) {
				t.Errorf("the clock shows %v, want %v", got, want)
			}
		})
	}
}

func TestAReturnOfTheClockEndsTheWaitForTheNextStepBack(t *testing.T) {
	var arrivals clock.Stopwatch
	for _, offset := range []time.Duration{
		0,
		20 * time.Minute,
		19 * time.Minute,
		21 * time.Minute,
		19*time.Minute + 50*time.Second,
	} {
		arrivals.Advance(telemetrytest.Epoch().Add(offset))
	}
	if got, want := arrivals.Now(), telemetrytest.Epoch().Add(21*time.Minute); !got.Equal(want) {
		t.Errorf("one batch behind after the clock had returned: now %v, want %v", got, want)
	}
}
