package heaptest

import (
	"runtime"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	heldBytes   = 64 << 20
	seenAtLeast = heldBytes / 2
)

func TestTheSamplerSeesABlockFreedBeforeItStops(t *testing.T) {
	before := SettledLive()
	sampler := startSampler(t)
	held := make([]byte, heldBytes)
	seen := sampler.taken.Load() + readingsInFlightAtStart
	waittest.Eventually(t, "a reading begins and ends with the block held", func() bool {
		return sampler.taken.Load() > seen
	})
	runtime.KeepAlive(held)
	if grown := sampler.Stop() - before; grown < seenAtLeast {
		t.Errorf("the peak grew %d bytes over a freed block of %d", grown, heldBytes)
	}
}

func TestMarkedLiveCountsABlockAllocatedAfterTheLastCollection(t *testing.T) {
	before := SettledLive()
	held := make([]byte, heldBytes)
	grown := MarkedLive() - before
	runtime.KeepAlive(held)
	if grown < seenAtLeast {
		t.Errorf("live grew %d bytes with a block of %d held", grown, heldBytes)
	}
}

func TestGrowthCountsTheBlockItBuilds(t *testing.T) {
	grown := Growth(func() any {
		return make([]byte, heldBytes)
	})
	if grown < seenAtLeast {
		t.Errorf("the heap grew %d bytes while a block of %d was built and held", grown, heldBytes)
	}
}
