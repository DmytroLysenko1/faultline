package clock_test

import (
	"bytes"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint/checkpointtest"
)

const clockSection = checkpoint.Tag(1)

func throughCheckpoint[T any](
	t *testing.T,
	write func(w *checkpoint.Writer),
	read func(r *checkpoint.Reader) T,
) (T, error) {
	t.Helper()
	return throughVersion(t, clock.FirstAgeingVersion, write, read)
}

func throughVersion[T any](
	t *testing.T,
	version uint32,
	write func(w *checkpoint.Writer),
	read func(r *checkpoint.Reader) T,
) (T, error) {
	t.Helper()
	r := checkpoint.NewReader(bytes.NewReader(checkpointtest.Section(t, version, clockSection, write)))
	r.Begin(clockSection)
	restored := read(r)
	r.End()
	return restored, r.Finish()
}

func restoreClock(t *testing.T, write func(w *checkpoint.Writer)) (clock.Stopwatch, error) {
	t.Helper()
	return throughCheckpoint(t, write, clock.Restore)
}

func TestARestoredClockKeepsItsEpochAndNeverGoesBack(t *testing.T) {
	tests := []struct {
		name     string
		readings []time.Duration
	}{
		{name: "never started", readings: nil},
		{name: "started and moved", readings: []time.Duration{0, 5 * time.Second}},
		{
			name:     "behind for a while",
			readings: []time.Duration{0, time.Hour, time.Minute},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var original clock.Stopwatch
			for _, offset := range tt.readings {
				original.Advance(telemetrytest.Epoch().Add(offset))
			}

			restored, err := restoreClock(t, original.WriteCheckpoint)

			if err != nil {
				t.Fatalf("restore: %v", err)
			}
			back := telemetrytest.Epoch().Add(time.Second)
			want, got := original.Advance(back), restored.Advance(back)
			if want != got || !original.Now().Equal(restored.Now()) {
				t.Errorf("after a reading from the past: original %s at %v, restored %s at %v",
					want, original.Now(), got, restored.Now())
			}
			if diff := cmp.Diff(original, restored); diff != "" {
				t.Errorf("clock mismatch (-original +restored):\n%s", diff)
			}
		})
	}
}

func TestAClockCheckpointIsAcceptedWhileItCanRunOn(t *testing.T) {
	startedAt := func(epoch time.Time, elapsed time.Duration) clock.Stopwatch {
		return clock.Stopwatch{
			Started: true,
			Epoch:   epoch,
			Elapsed: elapsed,
		}
	}
	const year = 365 * 24 * time.Hour
	start1970 := time.Unix(0, 0).UTC()
	behind := startedAt(telemetrytest.Epoch(), time.Minute)
	behind.BehindFrom = telemetrytest.Epoch().Add(time.Minute - clock.LongestStep)
	tests := []struct {
		name    string
		stored  clock.Stopwatch
		wantErr error
	}{
		{
			name:   "a server without a battery corrected from 1970 four times",
			stored: startedAt(telemetrytest.Epoch().Add(-4*56*year), 4*56*year),
		},
		{
			name:    "negative elapsed",
			stored:  startedAt(telemetrytest.Epoch(), -time.Second),
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name:   "10 years before the end of its range",
			stored: startedAt(start1970, math.MaxInt64-10*year),
		},
		{
			name:    "1 ns less than 10 years before the end of its range",
			stored:  startedAt(start1970, math.MaxInt64-10*year+1),
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name:    "shows a time before 1970",
			stored:  startedAt(start1970.Add(-time.Minute), 59*time.Second),
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name:    "shows a time after the last stamp NATS can put",
			stored:  startedAt(time.Unix(clock.LatestUnix, 0).UTC(), time.Second),
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name:    "behind since a moment within one step",
			stored:  behind,
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "not started but with an epoch",
			stored: clock.Stopwatch{
				Epoch: telemetrytest.Epoch(),
			},
			wantErr: checkpoint.ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := restoreClock(t, tt.stored.WriteCheckpoint); !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestAVersion1CheckpointHasNoObservationClockAndNoReadings(t *testing.T) {
	type read struct {
		Observed clock.Observed
		Mark     clock.Reading
		Next     uint64
	}
	epoch := telemetrytest.Epoch()

	got, err := throughVersion(t, 1, func(w *checkpoint.Writer) {
		w.Bool(true)
		w.Time(epoch)
		w.Duration(time.Hour)
		w.Uint(7)
	}, func(r *checkpoint.Reader) read {
		return read{
			Observed: clock.RestoreObserved(r),
			Mark:     clock.ReadReading(r, 9),
			Next:     r.Uint(),
		}
	})

	if err != nil {
		t.Fatalf("read: %v", err)
	}
	want := read{
		Observed: clock.Observed{
			Arrivals: clock.Stopwatch{
				Started: true,
				Epoch:   epoch,
				Elapsed: time.Hour,
			},
		},
		Next: 7,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("read from version 1 (-want +got):\n%s", diff)
	}
}
