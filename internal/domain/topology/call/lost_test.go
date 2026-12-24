package call_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
)

type verdict struct {
	CallerUnknown bool
	FailedCall    bool
	Unanswered    bool
}

func TestWhatALostHalfTells(t *testing.T) {
	tests := []struct {
		Name string
		Lost call.Lost
		Want verdict
	}{
		{
			Name: "a caller that failed",
			Lost: call.Lost{
				Side:   role.Caller,
				Failed: true,
			},
			Want: verdict{
				FailedCall: true,
				Unanswered: true,
			},
		},
		{
			Name: "a caller that succeeded",
			Lost: call.Lost{
				Side: role.Caller,
			},
			Want: verdict{
				Unanswered: true,
			},
		},
		{
			Name: "an evicted caller may have been answered",
			Lost: call.Lost{
				Side:    role.Caller,
				Failed:  true,
				Evicted: true,
			},
			Want: verdict{
				FailedCall: true,
			},
		},
		{
			Name: "a callee that succeeded",
			Lost: call.Lost{
				Side: role.Callee,
			},
			Want: verdict{
				CallerUnknown: true,
			},
		},
		{
			Name: "a callee that failed is no failure of the caller",
			Lost: call.Lost{
				Side:   role.Callee,
				Failed: true,
			},
			Want: verdict{
				CallerUnknown: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			got := verdict{
				CallerUnknown: tt.Lost.CallerUnknown(),
				FailedCall:    tt.Lost.FailedCall(),
				Unanswered:    tt.Lost.Unanswered(),
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("verdict mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
