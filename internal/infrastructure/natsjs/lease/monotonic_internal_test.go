package lease

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestALeaseCountsItsAgeOnTheMonotonicReadingOfItsClock(t *testing.T) {
	held := claimed(t, newFakeStore(productionTTL))

	stripped := held.origin.Round(0)

	if diff := cmp.Diff(true, held.origin != stripped); diff != "" {
		t.Errorf("the lease origin keeps a monotonic reading (-want +got):\n%s", diff)
	}
}
