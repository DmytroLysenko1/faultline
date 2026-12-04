package membudget_test

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
)

func TestBreakdownListsContributionsLargestFirstInMiB(t *testing.T) {
	parts := []membudget.Contribution{
		{
			Name:  "small",
			Bytes: 1 << 20,
		},
		{
			Name:  "large",
			Bytes: 3 << 19,
		},
		{
			Name:  "largest",
			Bytes: 5 << 20,
		},
	}
	want := "largest 5.0 MiB, large 1.5 MiB, small 1.0 MiB"
	if diff := cmp.Diff(want, membudget.Breakdown(parts)); diff != "" {
		t.Errorf("breakdown (-want +got):\n%s", diff)
	}
}

func TestEnforceAllowsEightyFivePercentOfTheLimit(t *testing.T) {
	type want struct {
		Applied int64
		Setting membudget.Setting
	}
	tests := []struct {
		Name    string
		Args    int64
		Want    want
		WantErr error
	}{
		{
			Name: "exactly the share of a 100 MiB limit",
			Args: 85 << 20,
			Want: want{
				Applied: 100 << 20,
				Setting: membudget.Setting{
					Bytes:  100 << 20,
					Source: membudget.SourceEnv,
				},
			},
		},
		{
			Name: "one byte over the share still applies the limit",
			Args: 85<<20 + 1,
			Want: want{
				Applied: 100 << 20,
			},
			WantErr: membudget.ErrOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			var got want
			setting, err := membudget.Enforce(membudget.Process{
				Requested: membudget.Requested{
					Value: "100MiB",
					Set:   true,
				},
				ReadCgroup: membudgettest.NoCgroup,
				SetMemoryLimit: func(limit int64) int64 {
					got.Applied = limit
					return limit
				},
			}, testPolicy, []membudget.Contribution{
				{
					Name:  "worst",
					Bytes: tt.Args,
				},
			})
			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("Enforce = %v, want %v", err, tt.WantErr)
			}
			got.Setting = setting
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("Enforce (-want +got):\n%s", diff)
			}
		})
	}
}
