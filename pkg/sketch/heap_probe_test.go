//go:build !race

package sketch_test

import (
	"runtime"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const overestimateSlackBytes = 32 << 10

func TestWorstCaseHeapBytesBoundsTheMeasuredArena(t *testing.T) {
	for _, budget := range []int{smallBudget, defaultBudget} {
		before := heaptest.InUse()
		arena := newArena(t, budget)
		measured := heaptest.InUse() - before
		runtime.KeepAlive(arena)

		bound := sketch.WorstCaseHeapBytes(budget)
		if measured > bound {
			t.Errorf("budget %d: measured heap %d B > WorstCaseHeapBytes %d B", budget, measured, bound)
		}
		if slack := measured/100 + overestimateSlackBytes; bound > measured+slack {
			t.Errorf("budget %d: WorstCaseHeapBytes %d B overestimates the measured %d B by more than %d B", budget,
				bound, measured, slack)
		}
	}
}
