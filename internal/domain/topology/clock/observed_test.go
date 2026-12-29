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

func data(observed *clock.Observed, offsets ...time.Duration) {
	for _, offset := range offsets {
		observed.Advance(telemetrytest.Epoch().Add(offset))
	}
}

func heartbeats(observed *clock.Observed, offsets ...time.Duration) {
	for _, offset := range offsets {
		observed.Heartbeat(telemetrytest.Epoch().Add(offset))
	}
}

func restoreObserved(t *testing.T, observed *clock.Observed) (clock.Observed, error) {
	t.Helper()
	return throughCheckpoint(t, observed.WriteCheckpoint, clock.RestoreObserved)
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
			var observed clock.Observed
			data(&observed, tt.offsets...)
			got := moved{
				Elapsed:    observed.Elapsed,
				LastDataAt: observed.LastDataAt.Sub(telemetrytest.Epoch()),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("clock of the data (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHeartbeatsBeforeTheFirstDataDoNotStartTheClock(t *testing.T) {
	var observed clock.Observed
	heartbeats(&observed, 0, time.Hour)
	onlyArrivals := clock.Observed{
		Arrivals: observed.Arrivals,
	}
	if observed != onlyArrivals {
		t.Errorf("heartbeats alone moved the clock to %+v", observed)
	}
	data(&observed, time.Hour)
	if got := observed; got.Elapsed != 0 || got.Pauses != (clock.Pauses{}) {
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
			var observed clock.Observed
			data(&observed, tt.offsets...)
			if got := observed.Pauses.ResumedAt; got != tt.want {
				t.Errorf("resumed at %d, want %d", got, tt.want)
			}
		})
	}
}

func TestAClockSetBackDuringHeartbeatsMarksTheResumeAfterARestore(t *testing.T) {
	var observed clock.Observed
	data(&observed, 0, 30*time.Second, 60*time.Second, 90*time.Second, 120*time.Second)
	heartbeats(&observed, 10*time.Second, 45*time.Second)
	restored, err := restoreObserved(t, &observed)
	if err != nil {
		t.Fatal(err)
	}
	observed = restored
	data(&observed, 50*time.Second)
	if got := observed.Pauses.ResumedAt; got != 125 {
		t.Errorf("resumed at %d, want 125", got)
	}
}

func TestAGapThatOnlyHeartbeatsShowMarksTheResume(t *testing.T) {
	var observed clock.Observed
	data(&observed, 0, 30*time.Second)
	heartbeats(&observed, 10*time.Minute)
	data(&observed, 40*time.Second)
	if got := observed.Pauses.ResumedAt; got != 65 {
		t.Errorf("resumed at %d, want 65", got)
	}
}

func TestAHeartbeatAheadDoesNotHideTheNextGap(t *testing.T) {
	var observed clock.Observed
	data(&observed, 0)
	heartbeats(&observed, 30*time.Second)
	data(&observed, 10*time.Second, 55*time.Second)
	if got := observed.Pauses.ResumedAt; got != 55 {
		t.Errorf("resumed at %d, want 55", got)
	}
}

func TestObservedCheckpointRefusesValuesOutOfRange(t *testing.T) {
	arrivals := clock.Stopwatch{
		Started: true,
		Epoch:   telemetrytest.Epoch(),
		Elapsed: time.Minute,
	}
	atEpoch := func(edit func(observed *clock.Observed)) clock.Observed {
		observed := clock.Observed{
			Arrivals:   arrivals,
			LastDataAt: telemetrytest.Epoch(),
			LowestAt:   telemetrytest.Epoch(),
			SeenAt:     40 * time.Second,
			Elapsed:    40 * time.Second,
		}
		edit(&observed)
		return observed
	}
	aged := func(elapsed time.Duration) clock.Observed {
		return atEpoch(func(observed *clock.Observed) {
			observed.Arrivals.Epoch = time.Unix(0, 0).UTC()
			observed.Arrivals.Elapsed, observed.SeenAt, observed.Elapsed = elapsed, elapsed, elapsed
		})
	}
	const tenYears = 10 * 365 * 24 * time.Hour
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
		"10 years left to age": {
			observed: aged(math.MaxUint32*time.Second - tenYears),
		},
		"1 ns less than 10 years left to age": {
			observed: aged(math.MaxUint32*time.Second - tenYears + 1),
			wantErr:  checkpoint.ErrCorrupt,
		},
		"aged longer than the arrivals show": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.Elapsed = observed.SeenAt + 1
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"last data after the last stamp NATS can put": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.LastDataAt = time.Unix(clock.LatestUnix+1, 0).UTC()
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"lowest stamp before 1970": {
			observed: atEpoch(func(observed *clock.Observed) {
				observed.LowestAt = time.Unix(-1, 0).UTC()
			}),
			wantErr: checkpoint.ErrCorrupt,
		},
		"time without data": {
			observed: clock.Observed{
				Arrivals: arrivals,
				Elapsed:  time.Second,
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
				Arrivals: arrivals,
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
		"previous resume after the last stop": {
			observed: paused(clock.Pauses{
				ResumedAt:  36,
				PreviousAt: 2,
				StoppedAt:  1,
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
			if _, err := restoreObserved(t, &tt.observed); !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
