package selfalert_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
)

func TestMergeKeepsTheLargerThresholdAndIgnoresUnset(t *testing.T) {
	type args struct {
		base  selfalert.Thresholds
		other selfalert.Thresholds
	}
	tests := []struct {
		Name string
		Args args
		Want selfalert.Thresholds
	}{
		{
			Name: "both unset",
		},
		{
			Name: "unset other keeps the base",
			Args: args{
				base: selfalert.Thresholds{
					WatermarkLag: time.Minute,
				},
			},
			Want: selfalert.Thresholds{
				WatermarkLag: time.Minute,
			},
		},
		{
			Name: "unset base takes the other",
			Args: args{
				other: selfalert.Thresholds{
					WatermarkLag: time.Minute,
				},
			},
			Want: selfalert.Thresholds{
				WatermarkLag: time.Minute,
			},
		},
		{
			Name: "the larger wins either way round",
			Args: args{
				base: selfalert.Thresholds{
					WatermarkLag: 2 * time.Minute,
				},
				other: selfalert.Thresholds{
					WatermarkLag: time.Minute,
				},
			},
			Want: selfalert.Thresholds{
				WatermarkLag: 2 * time.Minute,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, tt.Args.base.Merge(tt.Args.other)); diff != "" {
				t.Errorf("Merge (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.Want, tt.Args.other.Merge(tt.Args.base)); diff != "" {
				t.Errorf("Merge swapped (-want +got):\n%s", diff)
			}
		})
	}
}
