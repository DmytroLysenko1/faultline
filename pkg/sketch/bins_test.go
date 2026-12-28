package sketch_test

import (
	"encoding/binary"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

func uvarints(t *testing.T, bins []byte) []uint64 {
	t.Helper()
	var all []uint64
	for len(bins) > 0 {
		value, size := binary.Uvarint(bins)
		if size <= 0 {
			t.Fatalf("%x does not start with a uvarint", bins)
		}
		all, bins = append(all, value), bins[size:]
	}
	return all
}

func TestBinsListZerosThenStepsBetweenBinsWithTheirCounts(t *testing.T) {
	arena := newArena(t, smallBudget)
	filled := record(arena, []int64{0, 0, valueInBin(300), valueInBin(120), valueInBin(300), valueInBin(300)})
	tests := []struct {
		Name string
		Args *sketch.Sketch
		Want []uint64
	}{
		{
			Name: "two zeros, one sample in bin 120, three in bin 300",
			Args: filled,
			Want: []uint64{2, 2, 120, 1, 180, 3},
		},
		{
			Name: "no samples",
			Args: &sketch.Sketch{},
			Want: []uint64{0, 0},
		},
		{
			Name: "zeros only",
			Args: record(arena, []int64{0}),
			Want: []uint64{1, 0},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, uvarints(t, arena.AppendBins(nil, tt.Args))); diff != "" {
				t.Errorf("zeros, bins, then step and count of each bin (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBinsAreAppendedWithoutTouchingTheSketch(t *testing.T) {
	arena := newArena(t, smallBudget)
	filled := record(arena, []int64{valueInBin(7)})
	before := *filled
	first := arena.AppendBins([]byte("head"), filled)
	second := arena.AppendBins(nil, filled)
	if diff := cmp.Diff("head"+string(second), string(first)); diff != "" {
		t.Errorf("bins after existing bytes (-want +got):\n%s", diff)
	}
	if *filled != before {
		t.Errorf("the sketch became %+v, want %+v", *filled, before)
	}
}
