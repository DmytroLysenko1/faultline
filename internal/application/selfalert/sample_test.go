package selfalert_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const (
	ownerLetter     = "s"
	manyOwners      = 20
	listedOwners    = 16
	fewOwners       = 3
	reportedAt      = time.Minute
	subjectsOffered = 102
	reassigned      = 107
	lateDropped     = 105
	overLimit       = 52
	droppedSamples  = 43
	collapsedAdds   = 41

	pairingEvicted    = 61
	tombstonesEvicted = 62
	leftOutOfGraph    = 216
)

func crowd(count int) []resource.ServiceRef {
	owners := make([]resource.ServiceRef, 0, count)
	for index := range count {
		owners = append(owners, resource.ServiceRef{
			Namespace: telemetrytest.Namespace,
			Name:      strings.Repeat(ownerLetter, index+1),
		})
	}
	return owners
}

func observedSnapshot(owners []resource.ServiceRef, watermarkKnown bool) *topology.Snapshot {
	snapshot := &topology.Snapshot{
		Watermark:      telemetrytest.Epoch(),
		WatermarkKnown: watermarkKnown,
	}
	stats := &snapshot.TrafficStats
	stats.Subjects.Offered = subjectsOffered
	stats.Subjects.OnTime = 103
	stats.Subjects.LateDropped = lateDropped
	stats.Subjects.Reassigned = reassigned
	stats.Operations.Offered = 202
	stats.Operations.LateDropped = 205
	stats.Operations.Reassigned = 207
	stats.Overflow.Offered = 302
	stats.Overflow.LateDropped = 305
	stats.Overflow.Reassigned = 307
	stats.Sketch.CollapsedAdds = collapsedAdds
	stats.Sketch.DroppedSamples = droppedSamples
	stats.Cardinality.Operations = 51
	stats.Cardinality.OwnersOverLimit = overLimit
	stats.OwnersOverLimit = owners
	stats.SeriesLimitReached = true
	snapshot.PairingStats.Evicted = pairingEvicted
	snapshot.PairingStats.EvictedCaller = 63
	snapshot.PairingStats.Expired = 64
	snapshot.PairingStats.TombstoneEvicted = tombstonesEvicted
	snapshot.GraphStats.GraphOverflow = 71
	snapshot.GraphStats.UnansweredOverflow = 72
	snapshot.GraphStats.NodeOverflow = 73
	return snapshot
}

func observedSample(owners []resource.ServiceRef, watermarkKnown bool) *selfalert.Sample {
	return &selfalert.Sample{
		Now: telemetrytest.Epoch().Add(reportedAt),
		Graph: &selfalert.Graph{
			Watermark:          telemetrytest.Epoch(),
			WatermarkKnown:     watermarkKnown,
			OwnersOverLimit:    overLimit,
			Owners:             owners,
			SeriesLimitReached: true,
			Counted: selfalert.Totals{
				Offered:           subjectsOffered,
				Reassigned:        reassigned,
				LateDropped:       lateDropped,
				DroppedSamples:    droppedSamples,
				CollapsedAdds:     collapsedAdds,
				PairingEvicted:    pairingEvicted,
				TombstonesEvicted: tombstonesEvicted,
				LeftOutOfGraph:    leftOutOfGraph,
			},
		},
		Tokens: &selfalert.Tokens{
			Stale: true,
		},
	}
}

func TestASampleReadsTheSubjectsEngineAndListsAtMostSixteenOwnersOverTheLimit(t *testing.T) {
	type args struct {
		owners         []resource.ServiceRef
		watermarkKnown bool
	}
	tests := []struct {
		name string
		args args
		want *selfalert.Sample
	}{
		{
			name: "a crowd over the limit is listed by its first sixteen owners",
			args: args{
				owners:         crowd(manyOwners),
				watermarkKnown: true,
			},
			want: observedSample(crowd(listedOwners), true),
		},
		{
			name: "exactly sixteen owners are all listed",
			args: args{
				owners:         crowd(listedOwners),
				watermarkKnown: true,
			},
			want: observedSample(crowd(listedOwners), true),
		},
		{
			name: "a few owners are all listed",
			args: args{
				owners:         crowd(fewOwners),
				watermarkKnown: true,
			},
			want: observedSample(crowd(fewOwners), true),
		},
		{
			name: "no owners over the limit list nobody and an unknown watermark stays unknown",
			args: args{},
			want: observedSample(nil, false),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := &selfalert.Sample{
				Now: telemetrytest.Epoch().Add(reportedAt),
				Tokens: &selfalert.Tokens{
					Stale: true,
				},
			}
			got.Observe(observedSnapshot(tt.args.owners, tt.args.watermarkKnown), selfalert.Totals{})
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("sample (-want +got):\n%s", diff)
			}
		})
	}
}

func TestASampleCountsOnlyWhatGrewSinceTheRestoredTotals(t *testing.T) {
	tests := []struct {
		name string
		args selfalert.Totals
		want selfalert.Totals
	}{
		{
			name: "a life restored from smaller totals counts its own growth",
			args: selfalert.Totals{
				Offered:           100,
				Reassigned:        100,
				LateDropped:       100,
				DroppedSamples:    40,
				CollapsedAdds:     30,
				PairingEvicted:    60,
				TombstonesEvicted: 60,
				LeftOutOfGraph:    200,
			},
			want: selfalert.Totals{
				Offered:           2,
				Reassigned:        7,
				LateDropped:       5,
				DroppedSamples:    3,
				CollapsedAdds:     11,
				PairingEvicted:    1,
				TombstonesEvicted: 2,
				LeftOutOfGraph:    16,
			},
		},
		{
			name: "restored totals above the counters count from zero",
			args: selfalert.Totals{
				Offered:           1_000,
				Reassigned:        1_000,
				LateDropped:       1_000,
				DroppedSamples:    1_000,
				CollapsedAdds:     1_000,
				PairingEvicted:    1_000,
				TombstonesEvicted: 1_000,
				LeftOutOfGraph:    1_000,
			},
			want: selfalert.TotalsOf(observedSnapshot(nil, true)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := &selfalert.Sample{}
			got.Observe(observedSnapshot(nil, true), tt.args)
			if diff := cmp.Diff(tt.want, got.Graph.Counted); diff != "" {
				t.Errorf("counted (-want +got):\n%s", diff)
			}
		})
	}
}
