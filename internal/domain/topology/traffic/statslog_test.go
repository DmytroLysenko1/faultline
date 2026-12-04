package traffic_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func loggedTraffic() *traffic.Stats {
	return &traffic.Stats{
		Operations: stream.Stats{
			Series: 200,
		},
		Overflow: stream.Stats{
			Series: 300,
		},
		Sketch: sketch.ArenaStats{
			Budget:            8_388_608,
			InUse:             4_096,
			CollapsedAdds:     41,
			CollapsedSketches: 42,
			DroppedSamples:    43,
		},
		Cardinality: cardinality.Stats{
			Operations:      51,
			OwnersOverLimit: 52,
		},
		SeriesLimitReached: true,
	}
}

func TestTheCardinalityGroupNamesTheSeriesOfBothEnginesAndTheOwnersOverTheLimit(t *testing.T) {
	want := map[string]any{
		"operations":           int64(51),
		"operation_series":     int64(200),
		"overflow_series":      int64(300),
		"services_over_limit":  int64(52),
		"series_limit_reached": true,
	}
	if diff := cmp.Diff(want, logtest.AttrValues(loggedTraffic().CardinalityValue().Group())); diff != "" {
		t.Errorf("cardinality (-want +got):\n%s", diff)
	}
}

func TestTheSketchGroupNamesTheArenaUseAndWhatItCollapsedOrDropped(t *testing.T) {
	want := map[string]any{
		"entries_in_use":     int64(4_096),
		"budget":             int64(8_388_608),
		"collapsed_adds":     uint64(41),
		"collapsed_sketches": uint64(42),
		"dropped_samples":    uint64(43),
	}
	if diff := cmp.Diff(want, logtest.AttrValues(loggedTraffic().SketchValue().Group())); diff != "" {
		t.Errorf("sketch (-want +got):\n%s", diff)
	}
}
