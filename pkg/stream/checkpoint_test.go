package stream_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint/checkpointtest"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	restoreSeed      = 20261113
	restoreScenarios = 400
	windowsSection   = checkpoint.Tag(1)
)

type cellFormat struct {
	capacity int
}

func (cellFormat) WriteKey(w *checkpoint.Writer, key int) {
	w.Count(key)
}

func (c cellFormat) ReadKey(r *checkpoint.Reader) int {
	return r.Index(c.capacity)
}

func (cellFormat) WriteCell(w *checkpoint.Writer, c *cell) {
	w.Uint(c.requests)
}

func (cellFormat) ReadCell(r *checkpoint.Reader, c *cell) {
	c.requests = r.Uint()
}

func checkpointOf(t *testing.T, r *run) []byte {
	t.Helper()
	return checkpointtest.Section(t, 1, windowsSection, func(w *checkpoint.Writer) {
		r.watermark.WriteCheckpoint(w)
		r.windows.WriteCheckpoint(w, cellFormat{})
	})
}

func restoreRun(t *testing.T, data []byte, options stream.Options) (*run, error) {
	t.Helper()
	reader := checkpoint.NewReader(bytes.NewReader(data))
	reader.Begin(windowsSection)
	watermark, err := stream.RestoreWatermark(config, reader)
	if err != nil {
		return nil, err
	}
	recorder := newRecorder(t)
	windows, err := stream.Restore(config, options, recorder, reader, cellFormat{
		capacity: options.Capacity,
	})
	if err != nil {
		return nil, err
	}
	reader.End()
	return &run{t: t, watermark: watermark, windows: windows, recorder: recorder}, reader.Finish()
}

type afterRestart struct {
	Panes  []finalPane
	Closed []int
	Stats  stream.Stats
}

func continueWith(r *run, batches []batch, last batch) afterRestart {
	from, closedFrom := len(r.recorder.log), len(r.recorder.closed)
	for _, b := range batches {
		r.apply(b)
	}
	r.apply(last)
	stats := r.windows.Stats()
	stats.Capacity = 0
	return afterRestart{
		Panes:  r.recorder.log[from:],
		Closed: r.recorder.closed[closedFrom:],
		Stats:  stats,
	}
}

func TestRestoredWindowsContinueLikeTheOriginal(t *testing.T) {
	rng := rand.New(rand.NewPCG(restoreSeed, restoreSeed))
	for scenario := range restoreScenarios {
		generated := generate(rng)
		split := rng.IntN(len(generated.batches) + 1)
		early := rng.IntN(2) == 0
		original := newRun(t, early)
		for _, b := range generated.batches[:split] {
			original.apply(b)
		}
		data := checkpointOf(t, original)
		capacityAfter := capacity * (1 + rng.IntN(2))
		restored, err := restoreRun(t, data, stream.Options{Capacity: capacityAfter, Early: early})
		if err != nil {
			t.Fatalf("scenario %d: restore: %v", scenario, err)
		}
		if capacityAfter == capacity && !bytes.Equal(data, checkpointOf(t, restored)) {
			t.Fatalf("scenario %d: a restored engine writes other bytes", scenario)
		}

		flush := heartbeat(flushAfter(generated.last))
		want := continueWith(original, generated.batches[split:], flush)
		got := continueWith(restored, generated.batches[split:], flush)

		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("scenario %d, restored after batch %d into capacity %d (-original +restored):\n%s",
				scenario, split, capacityAfter, diff)
		}
	}
}

func TestASmallerCapacityRefusesTheCheckpoint(t *testing.T) {
	original := newRun(t, true)
	original.apply(randomBatch(rand.New(rand.NewPCG(1, 1)), epoch))

	_, err := restoreRun(t, checkpointOf(t, original), stream.Options{Capacity: capacity - 1, Early: true})

	if !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Errorf("err = %v, want the saved capacity refused", err)
	}
}

func restoreWatermark(t *testing.T, change func(watermark *stream.Watermark)) error {
	t.Helper()
	original := newRun(t, true)
	original.apply(randomBatch(rand.New(rand.NewPCG(1, 1)), epoch))
	change(original.watermark)
	_, err := restoreRun(t, checkpointOf(t, original), stream.Options{
		Capacity: capacity,
		Early:    true,
	})
	return err
}

func TestAWatermarkCheckpointRefusesCoverageItCouldNotReach(t *testing.T) {
	tests := []struct {
		name    string
		change  func(watermark *stream.Watermark)
		wantErr error
	}{
		{
			name: "as written",
			change: func(*stream.Watermark) {
			},
		},
		{
			name: "coverage 1 ns after the first watermark allows",
			change: func(watermark *stream.Watermark) {
				watermark.CoverageStart.Time = watermark.Current.Time.Add(1 - config.AllowedLateness)
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "no coverage",
			change: func(watermark *stream.Watermark) {
				watermark.CoverageStart = stream.Mark{}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "coverage without a watermark",
			change: func(watermark *stream.Watermark) {
				watermark.Current = stream.Mark{}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := restoreWatermark(t, tt.change)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestAWatermarkCheckpointHoldsOnlyTimesOfAnInt64OfNanoseconds(t *testing.T) {
	latest := time.Unix(0, math.MaxInt64)
	tests := []struct {
		name    string
		change  func(watermark *stream.Watermark)
		refusal string
	}{
		{
			name: "received at the latest time",
			change: func(watermark *stream.Watermark) {
				watermark.MaxReceivedAt.Time = latest
			},
		},
		{
			name: "received 1 ns after the latest time",
			change: func(watermark *stream.Watermark) {
				watermark.MaxReceivedAt.Time = latest.Add(1)
			},
			refusal: "a watermark time is out of range",
		},
		{
			name: "received 1 ns before the earliest time",
			change: func(watermark *stream.Watermark) {
				*watermark = stream.Watermark{
					MaxReceivedAt: stream.Mark{
						Time:  time.Unix(0, math.MinInt64).Add(-1),
						Known: true,
					},
				}
			},
			refusal: "a watermark time is out of range",
		},
		{
			name: "the candidate alone 1 ns after the latest time",
			change: func(watermark *stream.Watermark) {
				received := watermark.MaxReceivedAt
				watermark.Advance(latest.Add(1), stream.Mark{
					Time:  latest.Add(1),
					Known: true,
				})
				watermark.MaxReceivedAt = received
			},
			refusal: "a watermark time is out of range",
		},
		{
			name: "covered since one window after the earliest time",
			change: func(watermark *stream.Watermark) {
				watermark.CoverageStart.Time = time.Unix(0, math.MinInt64).Add(windowSize)
			},
		},
		{
			name: "covered since 1 ns less than one window after the earliest time",
			change: func(watermark *stream.Watermark) {
				watermark.CoverageStart.Time = time.Unix(0, math.MinInt64).Add(windowSize - 1)
			},
			refusal: "the coverage leaves no room for its first window",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := restoreWatermark(t, tt.change)

			var want error
			if tt.refusal != "" {
				want = checkpoint.ErrCorrupt
			}
			if !errors.Is(err, want) || err != nil && !strings.HasSuffix(err.Error(), tt.refusal) {
				t.Errorf("err = %v, want %v with the reason %q", err, want, tt.refusal)
			}
		})
	}
}

func TestAWatermarkCheckpointRefusesAWatermarkOffItsLatestCandidate(t *testing.T) {
	tests := map[string]func(watermark *stream.Watermark){
		"1 ns ahead": func(watermark *stream.Watermark) {
			watermark.Current.Time = watermark.Current.Time.Add(1)
		},
		"1 ns behind": func(watermark *stream.Watermark) {
			watermark.Current.Time = watermark.Current.Time.Add(-1)
			watermark.CoverageStart.Time = watermark.CoverageStart.Time.Add(-1)
		},
		"a candidate without a watermark": func(watermark *stream.Watermark) {
			watermark.Current, watermark.CoverageStart = stream.Mark{}, stream.Mark{}
		},
		"a watermark without a candidate": func(watermark *stream.Watermark) {
			*watermark = stream.Watermark{
				Current:       watermark.Current,
				MaxReceivedAt: watermark.MaxReceivedAt,
				CoverageStart: watermark.CoverageStart,
			}
		},
		"a candidate 1 ns after the newest receive time": func(watermark *stream.Watermark) {
			watermark.MaxReceivedAt.Time = watermark.Current.Time.Add(delay - 1)
		},
		"a candidate without a receive time": func(watermark *stream.Watermark) {
			watermark.MaxReceivedAt = stream.Mark{}
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			if err := restoreWatermark(t, change); !errors.Is(err, checkpoint.ErrCorrupt) {
				t.Errorf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestAWatermarkThatOnlyAdvancedIsRestored(t *testing.T) {
	known := func(moment time.Time) stream.Mark {
		return stream.Mark{
			Time:  moment,
			Known: true,
		}
	}
	tests := []struct {
		name    string
		advance func(watermark *stream.Watermark)
	}{
		{
			name: "no record yet",
			advance: func(*stream.Watermark) {
			},
		},
		{
			name: "a record without a time",
			advance: func(watermark *stream.Watermark) {
				watermark.Advance(at(0), stream.Mark{})
			},
		},
		{
			name: "a candidate at its receive time",
			advance: func(watermark *stream.Watermark) {
				watermark.Advance(at(0), known(at(0)))
			},
		},
		{
			name: "a candidate ahead of its receive time",
			advance: func(watermark *stream.Watermark) {
				watermark.Advance(at(0), known(at(time.Minute)))
			},
		},
		{
			name: "the receive clock steps back",
			advance: func(watermark *stream.Watermark) {
				watermark.Advance(at(time.Minute), known(at(time.Minute)))
				watermark.Advance(at(0), known(at(time.Hour)))
			},
		},
	}
	for _, tt := range tests {
		for _, behind := range []time.Duration{0, delay} {
			t.Run(fmt.Sprintf("%s, delay %s", tt.name, behind), func(t *testing.T) {
				delayed := config
				delayed.Delay = behind
				original, err := stream.NewWatermark(delayed)
				if err != nil {
					t.Fatalf("NewWatermark: %v", err)
				}
				tt.advance(original)
				written := checkpointtest.Section(t, 1, windowsSection, original.WriteCheckpoint)
				reader := checkpoint.NewReader(bytes.NewReader(written))
				reader.Begin(windowsSection)

				restored, err := stream.RestoreWatermark(delayed, reader)

				reader.End()
				if err := errors.Join(err, reader.Finish()); err != nil {
					t.Fatalf("restore: %v", err)
				}
				if !bytes.Equal(written, checkpointtest.Section(t, 1, windowsSection, restored.WriteCheckpoint)) {
					t.Error("the restored watermark writes other bytes")
				}
			})
		}
	}
}

func TestWindowsReachTheLastWindowOfTheirHorizon(t *testing.T) {
	r := newRun(t, true)
	untouched := r.windows.Reaches(0)
	begin(r.windows, stream.Mark{
		Time:  epoch,
		Known: true,
	}, epoch)
	r.windows.End()
	want := []bool{false, true, true, false}
	got := []bool{
		untouched,
		r.windows.Reaches(epoch.Add(50 * time.Second).UnixNano()),
		r.windows.Reaches(epoch.Add(60*time.Second - 1).UnixNano()),
		r.windows.Reaches(epoch.Add(60 * time.Second).UnixNano()),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("[no batch yet, last window, its last ns, next window] (-want +got):\n%s", diff)
	}
}

func TestWindowsStandAtTheWatermarkOfTheirLastBatch(t *testing.T) {
	original := newRun(t, true)
	if !original.windows.StandsAt(stream.Mark{}) {
		t.Errorf("windows without a batch do not stand at an unknown watermark")
	}
	original.apply(randomBatch(rand.New(rand.NewPCG(1, 1)), epoch))
	reached := original.watermark.Current
	ahead := stream.Mark{
		Time:  reached.Time.Add(1),
		Known: true,
	}
	want := []bool{true, false, false}
	got := []bool{
		original.windows.StandsAt(reached),
		original.windows.StandsAt(ahead),
		original.windows.StandsAt(stream.Mark{}),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("[at the watermark, 1 ns ahead, unknown] (-want +got):\n%s", diff)
	}
}
