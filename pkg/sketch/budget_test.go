package sketch_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

func TestBudgetReportsEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args int
		want []string
	}{
		{
			name: "exactly one full sketch",
			args: sketch.MaxEntriesPerSketch,
			want: nil,
		},
		{
			name: "the largest budget",
			args: 1 << 28,
			want: nil,
		},
		{
			name: "not a power of two renders as the config check does",
			args: 3000000,
			want: []string{"sketch.MaxEntries: 3000000 must be a power of two"},
		},
		{
			name: "below one full sketch",
			args: sketch.MaxEntriesPerSketch / 2,
			want: []string{"sketch.MaxEntries: 1024 must not be below one full sketch of 2048"},
		},
		{
			name: "above the largest budget",
			args: 1 << 29,
			want: []string{"sketch.MaxEntries: 536870912 must not be above 268435456"},
		},
		{
			name: "below one sketch and not a power of two at once",
			args: 3,
			want: []string{
				"sketch.MaxEntries: 3 must not be below one full sketch of 2048",
				"sketch.MaxEntries: 3 must be a power of two",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, fielderrtest.Render(sketch.ValidateBudget(tt.args))); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
