package journal_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

func histogramOf(t *testing.T, counts map[time.Duration]uint64) journal.Histogram {
	t.Helper()
	var histogram journal.Histogram
	for took, count := range counts {
		histogram[bucketOf(t, took)] += count
	}
	return histogram
}

func TestTheP99IsTheBoundThatHolds99PercentOfTheAnswers(t *testing.T) {
	type found struct {
		P99     journal.P99
		Counted bool
	}
	tests := []struct {
		name string
		args map[time.Duration]uint64
		want found
	}{
		{
			name: "no answers",
		},
		{
			name: "one slow answer in a hundred stays out",
			args: map[time.Duration]uint64{
				time.Millisecond: 99,
				time.Second:      1,
			},
			want: found{
				P99: journal.P99{
					Bound: time.Millisecond,
				},
				Counted: true,
			},
		},
		{
			name: "two slow answers in a hundred decide",
			args: map[time.Duration]uint64{
				time.Millisecond:       98,
				150 * time.Millisecond: 2,
			},
			want: found{
				P99: journal.P99{
					Bound: 200 * time.Millisecond,
				},
				Counted: true,
			},
		},
		{
			name: "beyond the last bound",
			args: map[time.Duration]uint64{
				3 * time.Second: 1,
			},
			want: found{
				P99: journal.P99{
					Bound: 2 * time.Second,
					Over:  true,
				},
				Counted: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			histogram := histogramOf(t, tt.args)
			var got found
			got.P99, got.Counted = histogram.P99()
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("p99 (-want +got):\n%s", diff)
			}
		})
	}
}
