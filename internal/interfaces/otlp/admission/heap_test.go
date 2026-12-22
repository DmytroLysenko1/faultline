package admission_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const heapEntries = 20_000

func TestABookEntryFitsItsHeapBudget(t *testing.T) {
	ids := make([]credential.ID, heapEntries)
	for index := range ids {
		ids[index] = numbered(index)
	}
	gate := newGate(t, unlimitedRate(), clocktest.NewManual(time.Unix(startSeconds, 0)))
	before := heaptest.InUse()
	for _, id := range ids {
		enterAndLeave(gate, id)
	}
	grown := heaptest.InUse() - before
	runtime.KeepAlive(gate)
	runtime.KeepAlive(ids)
	if perEntry := grown / heapEntries; perEntry > admission.EntryHeapBytes {
		t.Errorf("%d entries grew the heap by %d B, %d B an entry, want at most %d", heapEntries, grown, perEntry,
			admission.EntryHeapBytes)
	}
}
