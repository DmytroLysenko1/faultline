package membudget_test

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	testDefaultLimit = 1632 * size.MiB
	testPodMemory    = 2 * size.GiB
)

var testPolicy = membudget.Policy{
	Default:   testDefaultLimit,
	PodMemory: testPodMemory,
}

func TestMemoryLimitPicksItsSource(t *testing.T) {
	type args struct {
		requested membudget.Requested
		cgroup    func() ([]byte, error)
	}
	tests := []struct {
		name    string
		args    args
		want    membudget.Setting
		wantErr error
	}{
		{
			name: "GOMEMLIMIT in MiB",
			args: args{
				requested: membudget.Requested{
					Value: "1600MiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  1600 << 20,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "GOMEMLIMIT in plain bytes",
			args: args{
				requested: membudget.Requested{
					Value: "1073741824",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  1 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "GOMEMLIMIT in TiB",
			args: args{
				requested: membudget.Requested{
					Value: "1TiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  1 << 40,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "unset inside a 2 GiB container takes the manifest share",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("2147483648\n"),
			},
			want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceCgroup,
			},
		},
		{
			name: "unset inside a 1 GiB container scales down",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("1073741824\n"),
			},
			want: membudget.Setting{
				Bytes:  816 << 20,
				Source: membudget.SourceCgroup,
			},
		},
		{
			name: "unset with an unlimited cgroup falls back to the default",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("max\n"),
			},
			want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			name: "unset without a cgroup file falls back to the default",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			name: "GOMEMLIMIT in GiB",
			args: args{
				requested: membudget.Requested{
					Value: "2GiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  2 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "GOMEMLIMIT in KiB",
			args: args{
				requested: membudget.Requested{
					Value: "1638400KiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			want: membudget.Setting{
				Bytes:  1600 << 20,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "GOMEMLIMIT equal to the container limit is allowed",
			args: args{
				requested: membudget.Requested{
					Value: "2147483648B",
					Set:   true,
				},
				cgroup: membudgettest.CgroupFile("2147483648\n"),
			},
			want: membudget.Setting{
				Bytes:  2 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			name: "unparsable cgroup file falls back to the default",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("garbage\n"),
			},
			want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			name: "zero cgroup limit falls back to the default",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("0\n"),
			},
			want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			name: "huge cgroup limit does not overflow",
			args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("9223372036854771712\n"),
			},
			want: membudget.Setting{
				Bytes:  9223372036854771712 / 2048 * 1632,
				Source: membudget.SourceCgroup,
			},
		},
		{
			name: "off disables the budget and is refused",
			args: args{
				requested: membudget.Requested{
					Value: "off",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			wantErr: membudget.ErrMemoryLimitOff,
		},
		{
			name: "unparsable value is refused",
			args: args{
				requested: membudget.Requested{
					Value: "lots",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			wantErr: membudget.ErrMemoryLimitInvalid,
		},
		{
			name: "limit above the container would be OOMKilled before GC reacts",
			args: args{
				requested: membudget.Requested{
					Value: "3GiB",
					Set:   true,
				},
				cgroup: membudgettest.CgroupFile("2147483648\n"),
			},
			wantErr: membudget.ErrMemoryLimitContainer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var applied int64
			got, err := membudget.Enforce(membudget.Process{
				Requested:  tt.args.requested,
				ReadCgroup: tt.args.cgroup,
				SetMemoryLimit: func(limit int64) int64 {
					applied = limit
					return limit
				},
			}, testPolicy, nil)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Enforce = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("Enforce = %v, want a config refusal exactly when GOMEMLIMIT is refused", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("limit (-want +got):\n%s", diff)
			}
			if applied != tt.want.Bytes {
				t.Errorf("SetMemoryLimit got %d, want %d", applied, tt.want.Bytes)
			}
		})
	}
}

func TestAPolicyWithoutAWholeMiBOfDefaultOrPodIsRefused(t *testing.T) {
	tests := []struct {
		name    string
		args    membudget.Policy
		wantErr error
	}{
		{
			name: "zero default",
			args: membudget.Policy{
				PodMemory: testPodMemory,
			},
			wantErr: membudget.ErrPolicyInvalid,
		},
		{
			name: "default under one MiB",
			args: membudget.Policy{
				Default:   size.MiB - 1,
				PodMemory: testPodMemory,
			},
			wantErr: membudget.ErrPolicyInvalid,
		},
		{
			name: "default of exactly one MiB",
			args: membudget.Policy{
				Default:   size.MiB,
				PodMemory: testPodMemory,
			},
			wantErr: nil,
		},
		{
			name: "pod under one MiB",
			args: membudget.Policy{
				Default:   testDefaultLimit,
				PodMemory: size.MiB - 1,
			},
			wantErr: membudget.ErrPolicyInvalid,
		},
		{
			name: "pod of exactly one MiB",
			args: membudget.Policy{
				Default:   testDefaultLimit,
				PodMemory: size.MiB,
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := membudget.Enforce(membudget.Process{
				ReadCgroup: membudgettest.CgroupFile("2147483648\n"),
				SetMemoryLimit: func(limit int64) int64 {
					return limit
				},
			}, tt.args, nil)
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("Enforce = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) {
				t.Errorf("Enforce = %v, want a policy bug to stay a runtime failure", err)
			}
		})
	}
}
