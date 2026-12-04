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
	ownerNamespace  = "shop"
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
)

func crowd(count int) []resource.ServiceRef {
	owners := make([]resource.ServiceRef, 0, count)
	for index := range count {
		owners = append(owners, resource.ServiceRef{
			Namespace: ownerNamespace,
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
	stats.Sketch.CollapsedAdds = 41
	stats.Sketch.DroppedSamples = droppedSamples
	stats.Cardinality.Operations = 51
	stats.Cardinality.OwnersOverLimit = overLimit
	stats.OwnersOverLimit = owners
	stats.SeriesLimitReached = true
	return snapshot
}

func observedSample(owners []resource.ServiceRef, watermarkKnown bool) *selfalert.Sample {
	return &selfalert.Sample{
		Now:                telemetrytest.Epoch().Add(reportedAt),
		Watermark:          telemetrytest.Epoch(),
		WatermarkKnown:     watermarkKnown,
		Offered:            subjectsOffered,
		Reassigned:         reassigned,
		LateDropped:        lateDropped,
		OwnersOverLimit:    overLimit,
		Owners:             owners,
		SeriesLimitReached: true,
		DroppedSamples:     droppedSamples,
		TokensStale:        true,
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
				Now:         telemetrytest.Epoch().Add(reportedAt),
				TokensStale: true,
			}
			got.Observe(observedSnapshot(tt.args.owners, tt.args.watermarkKnown))
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("sample (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheListedOwnersCapIsSixteen(t *testing.T) {
	if diff := cmp.Diff(listedOwners, selfalert.ListedOwners); diff != "" {
		t.Errorf("ListedOwners (-want +got):\n%s", diff)
	}
}
