//go:build !race

package stream_test

import (
	"fmt"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/stream"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

type subjectCell [5]uint64

type subjectSink struct{}

func (subjectSink) Emit(int, stream.Pane, *subjectCell)     {}
func (subjectSink) Retire(int, stream.Window, *subjectCell) {}
func (subjectSink) Closed(int)                              {}

const overestimateSlack = 1.25

func TestWorstCaseHeapBytesBoundsTheMeasuredHeap(t *testing.T) {
	for _, series := range []int{70_000, 100_000} {
		t.Run(fmt.Sprintf("%d series", series), func(t *testing.T) {
			measured := measureHeap(t, series)
			estimate := uint64(stream.WorstCaseHeapBytes[int, subjectCell](config, series))
			t.Logf("measured %d B, estimate %d B", measured, estimate)
			if measured > estimate || float64(estimate) > float64(measured)*overestimateSlack {
				t.Fatalf("measured %d B, estimate %d B: want measured ≤ estimate ≤ %.2f × measured", measured, estimate,
					overestimateSlack)
			}
		})
	}
}

func measureHeap(t *testing.T, series int) uint64 {
	t.Helper()
	return heaptest.Growth(func() any {
		options := stream.Options{
			Capacity: series,
		}
		windows, err := stream.New[int, subjectCell](config, options, subjectSink{})
		if err != nil {
			t.Fatal(err)
		}
		fillEverySeries(windows, series)
		return windows
	})
}

func fillEverySeries(windows *stream.Windows[int, subjectCell], series int) {
	now := at(0)
	mark := stream.Mark{
		Time:  now,
		Known: true,
	}
	begin(windows, mark, now)
	for key := range series {
		windows.Locate(key, now)
	}
	windows.End()
}
