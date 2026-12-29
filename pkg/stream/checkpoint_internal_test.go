package stream

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint/checkpointtest"
)

type countSink struct{}

func (countSink) Emit(int, Pane, *uint64)     {}
func (countSink) Retire(int, Window, *uint64) {}
func (countSink) Closed(int)                  {}

type countFormat struct{}

func (countFormat) WriteKey(w *checkpoint.Writer, key int)    { w.Count(key) }
func (countFormat) ReadKey(r *checkpoint.Reader) int          { return r.Index(internalCapacity) }
func (countFormat) WriteCell(w *checkpoint.Writer, c *uint64) { w.Uint(*c) }
func (countFormat) ReadCell(r *checkpoint.Reader, c *uint64)  { *c = r.Uint() }

const internalCapacity = 4

var internalConfig = Config{Size: 10 * time.Second, Delay: 30 * time.Second, AllowedLateness: 30 * time.Second,
	SlackWindows: 2}

func liveWindows(t *testing.T) *Windows[int, uint64] {
	t.Helper()
	w, err := New[int, uint64](internalConfig, Options{Capacity: internalCapacity}, countSink{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	w.Begin(Mark{Time: now, Known: true}, now)
	for key := range internalCapacity {
		cell, _, _ := w.Locate(key, now.Add(-time.Duration(key)*internalConfig.Size))
		*cell++
	}
	w.End()
	return w
}

func restoreFrom(t *testing.T, w *Windows[int, uint64]) error {
	t.Helper()
	written := checkpointtest.Section(t, 1, 1, func(out *checkpoint.Writer) {
		w.WriteCheckpoint(out, countFormat{})
	})
	reader := checkpoint.NewReader(bytes.NewReader(written))
	reader.Begin(1)
	if _, err := Restore[int, uint64](internalConfig, Options{Capacity: internalCapacity}, countSink{}, reader,
		countFormat{}); err != nil {
		return err
	}
	reader.End()
	return reader.Finish()
}

func firstLiveBucket(t *testing.T, w *Windows[int, uint64]) *bucket {
	t.Helper()
	for position := range w.buckets {
		if w.buckets[position].live {
			return &w.buckets[position]
		}
	}
	t.Fatal("no live window")
	return nil
}

func TestAWindowOffTheHorizonIsRefused(t *testing.T) {
	tests := []struct {
		name   string
		damage func(w *Windows[int, uint64])
	}{
		{name: "a window one ring ahead", damage: func(w *Windows[int, uint64]) {
			firstLiveBucket(t, w).windowID += w.slotsPer
		}},
		{name: "a window one ring behind", damage: func(w *Windows[int, uint64]) {
			firstLiveBucket(t, w).windowID -= w.slotsPer
		}},
		{name: "the window right after the horizon", damage: func(w *Windows[int, uint64]) {
			b := &w.buckets[floorMod(w.batch.firstLive, w.slotsPer)]
			b.windowID, b.final = w.batch.firstLive+w.slotsPer, false
		}},
		{name: "a closed window not marked final", damage: func(w *Windows[int, uint64]) {
			b := firstLiveBucket(t, w)
			b.final = !b.final
		}},
		{name: "live windows without a known mark", damage: func(w *Windows[int, uint64]) {
			w.batch.known = false
		}},
	}
	if err := restoreFrom(t, liveWindows(t)); err != nil {
		t.Fatalf("an undamaged engine: %v", err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := liveWindows(t)
			tt.damage(w)

			err := restoreFrom(t, w)

			if !errors.Is(err, checkpoint.ErrCorrupt) {
				t.Errorf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}
