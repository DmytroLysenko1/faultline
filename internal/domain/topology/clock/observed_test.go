package clock_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

type journalClocks struct {
	Arrivals clock.Monotonic
	Observed clock.Observed
}

func (c *journalClocks) data(offsets ...time.Duration) {
	for _, offset := range offsets {
		at := telemetrytest.Epoch().Add(offset)
		c.Arrivals.Advance(at)
		c.Observed.Advance(&c.Arrivals, at)
	}
}

func (c *journalClocks) heartbeats(offsets ...time.Duration) {
	for _, offset := range offsets {
		at := telemetrytest.Epoch().Add(offset)
		c.Arrivals.Advance(at)
		c.Observed.Heartbeat(at)
	}
}

func (c *journalClocks) restored() (clock.Observed, error) {
	return throughCheckpoint(c.Observed.WriteCheckpoint, func(r *checkpoint.Reader) clock.Observed {
		return clock.RestoreObserved(r, &c.Arrivals)
	})
}

func TestObservedAdvance(t *testing.T) {
	type moved struct {
		Elapsed    time.Duration
		LastDataAt time.Duration
	}
	tests := []struct {
		name    string
		offsets []time.Duration
		want    moved
	}{
		{
			name:    "the first data batch only starts the clock",
			offsets: []time.Duration{0},
		},
		{
			name:    "a usual gap counts whole",
			offsets: []time.Duration{0, 30 * time.Second},
			want: moved{
				Elapsed:    30 * time.Second,
				LastDataAt: 30 * time.Second,
			},
		},
		{
			name:    "the longest step counts whole",
			offsets: []time.Duration{0, 35 * time.Second},
			want: moved{
				Elapsed:    35 * time.Second,
				LastDataAt: 35 * time.Second,
			},
		},
		{
			name:    "a longer gap counts as the longest step",
			offsets: []time.Duration{0, 36 * time.Second},
			want: moved{
				Elapsed:    35 * time.Second,
				LastDataAt: 36 * time.Second,
			},
		},
		{
			name:    "an outage of 25 h counts as one step",
			offsets: []time.Duration{0, 25 * time.Hour},
			want: moved{
				Elapsed:    35 * time.Second,
				LastDataAt: 25 * time.Hour,
			},
		},
		{
			name:    "a redelivered batch counts nothing",
			offsets: []time.Duration{0, time.Second, time.Second},
			want: moved{
				Elapsed:    time.Second,
				LastDataAt: time.Second,
			},
		},
		{
			name:    "a jump back counts nothing",
			offsets: []time.Duration{0, time.Minute, 0, time.Minute},
			want: moved{
				Elapsed:    35 * time.Second,
				LastDataAt: time.Minute,
			},
		},
		{
			name:    "a jump ahead counts one step and then stands",
			offsets: []time.Duration{0, 26 * time.Hour, time.Second, 2 * time.Second},
			want: moved{
				Elapsed:    35 * time.Second,
				LastDataAt: 26 * time.Hour,
			},
		},
		{
			name:    "gaps under a second add up",
			offsets: []time.Duration{0, 600 * time.Millisecond, 1200 * time.Millisecond},
			want: moved{
				Elapsed:    1200 * time.Millisecond,
				LastDataAt: 1200 * time.Millisecond,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var clocks journalClocks
			clocks.data(tt.offsets...)
			got := moved{
				Elapsed:    clocks.Observed.Elapsed,
				LastDataAt: clocks.Observed.LastDataAt.Sub(telemetrytest.Epoch()),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("clock of the data (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHeartbeatsBeforeTheFirstDataDoNotStartTheClock(t *testing.T) {
	var clocks journalClocks
	clocks.heartbeats(0, time.Hour)
	if clocks.Observed != (clock.Observed{}) {
		t.Errorf("heartbeats alone moved the clock to %+v", clocks.Observed)
	}
	clocks.data(time.Hour)
	if got := clocks.Observed; got.Elapsed != 0 || got.Pauses != (clock.Pauses{}) {
		t.Errorf("the first data after an hour of heartbeats: %+v, want no time and no pause", got)
	}
}

func TestAPauseLongerThanTheStepMarksTheResume(t *testing.T) {
	everyHalfMinute := func(last time.Duration, then ...time.Duration) []time.Duration {
		var offsets []time.Duration
		for offset := time.Duration(0); offset <= last; offset += 30 * time.Second {
			offsets = append(offsets, offset)
		}
		return append(offsets, then...)
	}
	tests := []struct {
		name    string
		offsets []time.Duration
		want    clock.Reading
	}{
		{
			name:    "the first data batch is no resume",
			offsets: []time.Duration{0},
		},
		{
			name:    "a gap of the longest step",
			offsets: []time.Duration{0, 10 * time.Second, 45 * time.Second},
		},
		{
			name:    "a gap 1 ns longer",
			offsets: []time.Duration{0, 10 * time.Second, 45*time.Second + 1},
			want:    45,
		},
		{
			name:    "an outage of 25 h",
			offsets: []time.Duration{0, 10 * time.Second, 25 * time.Hour, 25*time.Hour + 5*time.Second},
			want:    45,
		},
		{
			name:    "the latest of two",
			offsets: []time.Duration{0, time.Hour, 2 * time.Hour},
			want:    70,
		},
		{
			name:    "a jump back and a repeated batch",
			offsets: []time.Duration{0, time.Hour, time.Minute, time.Hour},
			want:    35,
		},
		{
			name:    "a clock set back by 35 s",
			offsets: everyHalfMinute(time.Minute, 25*time.Second),
		},
		{
			name:    "a clock set back by 36 s",
			offsets: everyHalfMinute(time.Minute, 24*time.Second),
			want:    60,
		},
		{
			name:    "a clock set back by 90 s, the second batch follows it",
			offsets: everyHalfMinute(2*time.Minute, 30*time.Second, 65*time.Second),
			want:    120,
		},
		{
			name:    "35 s after a clock set back by 30 s",
			offsets: everyHalfMinute(time.Minute, 30*time.Second, 65*time.Second),
		},
		{
			name:    "a gap of 36 s after a clock set back by 30 s",
			offsets: everyHalfMinute(time.Minute, 30*time.Second, 66*time.Second),
			want:    66,
		},
		{
			name:    "two batches over 40 s after a clock set back by 30 s",
			offsets: everyHalfMinute(time.Minute, 30*time.Second, 50*time.Second, 70*time.Second),
			want:    70,
		},
		{
			name:    "two batches of 30 s after a clock set back by 30 s",
			offsets: everyHalfMinute(time.Minute, 30*time.Second, 60*time.Second, 65*time.Second, 95*time.Second),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var clocks journalClocks
			clocks.data(tt.offsets...)
			if got := clocks.Observed.Pauses.ResumedAt; got != tt.want {
				t.Errorf("resumed at %d, want %d", got, tt.want)
			}
		})
	}
}

func TestAClockSetBackDuringHeartbeatsMarksTheResumeAfterARestore(t *testing.T) {
	var clocks journalClocks
	clocks.data(0, 30*time.Second, 60*time.Second, 90*time.Second, 120*time.Second)
	clocks.heartbeats(10*time.Second, 45*time.Second)
	restored, err := clocks.restored()
	if err != nil {
		t.Fatal(err)
	}
	clocks.Observed = restored
	clocks.data(50 * time.Second)
	if got := clocks.Observed.Pauses.ResumedAt; got != 125 {
		t.Errorf("resumed at %d, want 125", got)
	}
}

func TestAGapThatOnlyHeartbeatsShowMarksTheResume(t *testing.T) {
	var clocks journalClocks
	clocks.data(0, 30*time.Second)
	clocks.heartbeats(10 * time.Minute)
	clocks.data(40 * time.Second)
	if got := clocks.Observed.Pauses.ResumedAt; got != 65 {
		t.Errorf("resumed at %d, want 65", got)
	}
}

func TestAHeartbeatAheadDoesNotHideTheNextGap(t *testing.T) {
	var clocks journalClocks
	clocks.data(0)
	clocks.heartbeats(30 * time.Second)
	clocks.data(10*time.Second, 55*time.Second)
	if got := clocks.Observed.Pauses.ResumedAt; got != 55 {
		t.Errorf("resumed at %d, want 55", got)
	}
}

func TestObservedCheckpointRefusesValuesOutOfRange(t *testing.T) {
	atEpoch := func(edit func(observed *clock.Observed)) clock.Observed {
		observed := clock.Observed{
			LastDataAt: telemetrytest.Epoch(),
			LowestAt:   telemetrytest.Epoch(),
			Elapsed:    40 * time.Second,
		}
		edit(&observed)
		return observed
	}
	paused := func(pauses clock.Pauses) clock.Observed {
		return atEpoch(func(observed *clock.Observed) {
			observed.Pauses = pauses
		})
	}
	tests := map[string]struct {
		observed clock.Observed
		wantErr  error
	}{
		"in range": {
			observed: paused(clock.Pauses{
				ResumedAt:    40,
				PreviousAt:   40,
				StoppedAt:    40,
				VisibleChain: 40,
			}),
		},
		"negative": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.Elapsed = -time.Second
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"over the mark range": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.Elapsed = (math.MaxUint32 + 1) * time.Second
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"time without data": {
			observed: clock.Observed{
				Elapsed: time.Second,
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		"seen ahead of the arrivals": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.SeenAt = time.Minute + 1
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"lowest stamp after the last data": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.LowestAt = observed.LastDataAt.Add(1)
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"no lowest stamp": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.LowestAt = time.Time{}
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"lowest stamp without data": {
			observed: clock.Observed{
				LowestAt: telemetrytest.Epoch(),
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		"resumed ahead of the clock": {
			observed: paused(clock.Pauses{
				ResumedAt: 41,
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"previous resume after the last": {
			observed: paused(clock.Pauses{
				ResumedAt:    36,
				PreviousAt:   37,
				StoppedAt:    1,
				VisibleChain: 1,
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"stopped after the resume": {
			observed: paused(clock.Pauses{
				ResumedAt: 36,
				StoppedAt: 37,
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"chain begins after the last stop": {
			observed: paused(clock.Pauses{
				ResumedAt:    36,
				StoppedAt:    1,
				VisibleChain: 2,
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			clocks := journalClocks{
				Arrivals: clock.Monotonic{
					Elapsed: time.Minute,
				},
				Observed: tt.observed,
			}
			if _, err := clocks.restored(); !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
