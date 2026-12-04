package matcher_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

func TestThePairingStatsLogEveryCounterUnderItsName(t *testing.T) {
	stats := &matcher.Stats{
		Observed:         21,
		Matched:          5,
		Duplicate:        1,
		Unpairable:       2,
		Evicted:          3,
		Expired:          4,
		Pending:          7,
		ExpiredCaller:    8,
		EvictedCaller:    9,
		TombstoneEvicted: 6,
	}
	want := map[string]any{
		"observed":          uint64(21),
		"matched":           uint64(5),
		"duplicate":         uint64(1),
		"unpairable":        uint64(2),
		"evicted":           uint64(3),
		"expired":           uint64(4),
		"pending":           uint64(7),
		"expired_caller":    uint64(8),
		"evicted_caller":    uint64(9),
		"tombstone_evicted": uint64(6),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(stats.LogValue().Group())); diff != "" {
		t.Errorf("pairing (-want +got):\n%s", diff)
	}
}
