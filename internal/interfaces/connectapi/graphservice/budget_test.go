package graphservice_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const (
	limitNodes         = 10_000
	limitEdges         = 50_000
	worstAtGraphLimits = 257_762_560
)

var budgetEnv = fielderrtest.Names{
	graphservice.FieldResponseBudget: "API_RESPONSE_BUDGET",
}

func TestTheResponseBudgetMustHoldTheWorstResponseAtTheGraphLimits(t *testing.T) {
	tests := []struct {
		name string
		args int64
		want []string
	}{
		{
			name: "exactly the worst response",
			args: worstAtGraphLimits,
			want: nil,
		},
		{
			name: "one byte short",
			args: worstAtGraphLimits - 1,
			want: []string{
				"API_RESPONSE_BUDGET: 257762559 must not be below the worst response at the graph limits (257762560)",
			},
		},
		{
			name: "below renders as the config check does",
			args: 128 << 20,
			want: []string{
				"API_RESPONSE_BUDGET: 134217728 must not be below the worst response at the graph limits (257762560)",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := graphservice.ValidateResponseBudget(tt.args, limitNodes, limitEdges)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, budgetEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheServedResponseBudgetStaysBetweenAMebibyteAndAGibibyte(t *testing.T) {
	tests := []struct {
		name string
		args int64
		want []string
	}{
		{
			name: "one byte short of a mebibyte",
			args: 1<<20 - 1,
			want: []string{"API_RESPONSE_BUDGET: 1048575B must not be below 1MiB"},
		},
		{
			name: "a mebibyte",
			args: 1 << 20,
			want: nil,
		},
		{
			name: "a gibibyte",
			args: 1 << 30,
			want: nil,
		},
		{
			name: "one byte above a gibibyte",
			args: 1<<30 + 1,
			want: []string{"API_RESPONSE_BUDGET: 1073741825B must not be above 1GiB"},
		},
		{
			name: "two gibibytes",
			args: 2 << 30,
			want: []string{"API_RESPONSE_BUDGET: 2GiB must not be above 1GiB"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := graphservice.ValidateServedResponseBudget(tt.args)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err, budgetEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
