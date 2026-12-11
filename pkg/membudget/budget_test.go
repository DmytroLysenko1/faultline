package membudget_test

import (
	"errors"
	"io/fs"
	"os"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const overBudgetMessage = "worst-case memory exceeds the budget: 90.0 MiB > 85% of GOMEMLIMIT 100.0 MiB " +
	"(journal 60.0 MiB, graph 30.0 MiB)"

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
		name    string
		args    int64
		want    want
		wantErr error
	}{
		{
			name: "exactly the share of a 100 MiB limit",
			args: 85 << 20,
			want: want{
				Applied: 100 << 20,
				Setting: membudget.Setting{
					Bytes:  100 << 20,
					Source: membudget.SourceEnv,
				},
			},
		},
		{
			name: "one byte over the share still applies the limit",
			args: 85<<20 + 1,
			want: want{
				Applied: 100 << 20,
			},
			wantErr: membudget.ErrOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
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
					Bytes: tt.args,
				},
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Enforce = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("Enforce = %v, want a config refusal exactly when the budget is exceeded", err)
			}
			got.Setting = setting
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Enforce (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnOverBudgetCheckTellsTheOperatorWhatTookTheMemory(t *testing.T) {
	type args struct {
		parts []membudget.Contribution
		limit int64
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "within the share",
			args: args{
				parts: []membudget.Contribution{
					{
						Name:  "journal",
						Bytes: 85 << 20,
					},
				},
				limit: 100 << 20,
			},
		},
		{
			name: "over the share",
			args: args{
				parts: []membudget.Contribution{
					{
						Name:  "graph",
						Bytes: 30 << 20,
					},
					{
						Name:  "journal",
						Bytes: 60 << 20,
					},
				},
				limit: 100 << 20,
			},
			want:    overBudgetMessage,
			wantErr: membudget.ErrOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := membudget.Check(tt.args.parts, tt.args.limit)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Check = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("Check = %v, want a config refusal exactly when the budget is exceeded", err)
			}
			if diff := cmp.Diff(tt.want, difftest.ErrText(err)); diff != "" {
				t.Errorf("operator message (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheCgroupLimitIsReadFromTheCgroupV2MemoryMaxFile(t *testing.T) {
	type read struct {
		Content []byte
		Missing bool
		Message string
	}
	content, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	want := read{
		Content: content,
		Missing: errors.Is(err, fs.ErrNotExist),
		Message: difftest.ErrText(err),
	}
	content, err = membudget.ReadCgroupMemoryMax()
	got := read{
		Content: content,
		Missing: errors.Is(err, fs.ErrNotExist),
		Message: difftest.ErrText(err),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("cgroup read (-want +got):\n%s", diff)
	}
}
