package journal

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
)

const (
	groupedSpans = 64
	groupingRuns = 50
)

func TestABatchOfOnePartitionIsTakenWithoutSortingIt(t *testing.T) {
	tests := []struct {
		name            string
		args            int
		want            uint16
		wantAllocations float64
	}{
		{
			name:            "a journal of one partition",
			args:            1,
			wantAllocations: 1,
		},
		{
			name:            "one trace in a journal of eight partitions",
			args:            8,
			want:            5,
			wantAllocations: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spans := make([]span.Span, groupedSpans)
			var groups []partitionSpans
			allocations := testing.AllocsPerRun(groupingRuns, func() {
				groups = groupByPartition(spans, tt.args)
			})

			if len(groups) != 1 || groups[0].partition != tt.want || len(groups[0].spans) != groupedSpans {
				t.Fatalf("groups = %+v, want all %d spans in partition %d", groups, groupedSpans, tt.want)
			}
			if allocations > tt.wantAllocations {
				t.Errorf("grouping allocates %.0f times, want at most %.0f and no copy of the spans", allocations, tt.wantAllocations)
			}
		})
	}
}
