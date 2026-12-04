package stream_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func TestTheEngineStatsLogEveryCounterUnderItsName(t *testing.T) {
	stats := &stream.Stats{
		Series:       100,
		Capacity:     101,
		Offered:      102,
		OnTime:       103,
		LateAccepted: 104,
		LateDropped:  105,
		NoWatermark:  106,
		Reassigned:   107,
		PanesEarly:   108,
		PanesOnTime:  109,
		PanesLate:    110,
		Retired:      111,
	}
	want := map[string]any{
		"series":                int64(100),
		"capacity":              int64(101),
		"offered":               uint64(102),
		"on_time":               uint64(103),
		"late_accepted":         uint64(104),
		"late_dropped":          uint64(105),
		"no_watermark":          uint64(106),
		"clock_skew_reassigned": uint64(107),
		"panes_early":           uint64(108),
		"panes_on_time":         uint64(109),
		"panes_late":            uint64(110),
		"retired":               uint64(111),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(stats.LogValue().Group())); diff != "" {
		t.Errorf("engine (-want +got):\n%s", diff)
	}
}
