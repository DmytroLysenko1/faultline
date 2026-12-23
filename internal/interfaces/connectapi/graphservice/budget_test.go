package graphservice_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const (
	limitNodes         = 10_000
	limitEdges         = 50_000
	worstAtGraphLimits = 257_762_560
	treeAtGraphLimits  = 58_720_000
	jsonAtGraphLimits  = 74_721_024
	smallNodes         = 1
	smallEdges         = 1
)

func TestTheResponseBudgetStaysInItsRangeAndHoldsTheWorstResponseAtTheGraphLimits(t *testing.T) {
	type args struct {
		budget   int64
		maxNodes int
		maxEdges int
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "exactly the worst response",
			args: args{
				budget:   worstAtGraphLimits,
				maxNodes: limitNodes,
				maxEdges: limitEdges,
			},
		},
		{
			name: "one byte short",
			args: args{
				budget:   worstAtGraphLimits - 1,
				maxNodes: limitNodes,
				maxEdges: limitEdges,
			},
			want: []string{
				"graphservice.ResponseBudget: 257762559 must not be below the worst response at the graph limits (257762560)",
			},
		},
		{
			name: "a budget above the range floor but below the worst response",
			args: args{
				budget:   128 << 20,
				maxNodes: limitNodes,
				maxEdges: limitEdges,
			},
			want: []string{
				"graphservice.ResponseBudget: 134217728 must not be below the worst response at the graph limits (257762560)",
			},
		},
		{
			name: "one byte short of a mebibyte",
			args: args{
				budget:   1<<20 - 1,
				maxNodes: smallNodes,
				maxEdges: smallEdges,
			},
			want: []string{"graphservice.ResponseBudget: 1048575B must not be below 1MiB"},
		},
		{
			name: "a mebibyte",
			args: args{
				budget:   1 << 20,
				maxNodes: smallNodes,
				maxEdges: smallEdges,
			},
		},
		{
			name: "a gibibyte",
			args: args{
				budget:   1 << 30,
				maxNodes: limitNodes,
				maxEdges: limitEdges,
			},
		},
		{
			name: "one byte above a gibibyte",
			args: args{
				budget:   1<<30 + 1,
				maxNodes: smallNodes,
				maxEdges: smallEdges,
			},
			want: []string{"graphservice.ResponseBudget: 1073741825B must not be above 1GiB"},
		},
		{
			name: "two gibibytes",
			args: args{
				budget:   2 << 30,
				maxNodes: smallNodes,
				maxEdges: smallEdges,
			},
			want: []string{"graphservice.ResponseBudget: 2GiB must not be above 1GiB"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := graphservice.ValidateResponseBudget(tt.args.budget, tt.args.maxNodes, tt.args.maxEdges)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheWorstResponseRefusalNamesTheGraphLimitsItIsDerivedFrom(t *testing.T) {
	err := graphservice.ValidateResponseBudget(worstAtGraphLimits-1, limitNodes, limitEdges)

	leaves := fielderr.Leaves(err)
	if len(leaves) != 1 {
		t.Fatalf("Leaves = %v, want one refusal", leaves)
	}
	if diff := cmp.Diff([]fielderr.Name{traffic.FieldMaxNodes, traffic.FieldMaxEdges}, leaves[0].Inputs); diff != "" {
		t.Errorf("inputs (-want +got):\n%s", diff)
	}
}

func TestAWrittenResponseWeighsItsTreeAndItsJSON(t *testing.T) {
	if weight := graphservice.WrittenWeight(limitNodes, limitEdges); weight != treeAtGraphLimits+jsonAtGraphLimits {
		t.Errorf("a written response weighs %d, want the tree %d and the JSON %d", weight, treeAtGraphLimits, jsonAtGraphLimits)
	}
}
