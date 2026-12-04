package membudget_test

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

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
		Name    string
		Args    args
		Want    membudget.Setting
		WantErr error
	}{
		{
			Name: "GOMEMLIMIT in MiB",
			Args: args{
				requested: membudget.Requested{
					Value: "1600MiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  1600 << 20,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "GOMEMLIMIT in plain bytes",
			Args: args{
				requested: membudget.Requested{
					Value: "1073741824",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  1 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "GOMEMLIMIT in TiB",
			Args: args{
				requested: membudget.Requested{
					Value: "1TiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  1 << 40,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "unset inside a 2 GiB container takes the manifest share",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("2147483648\n"),
			},
			Want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceCgroup,
			},
		},
		{
			Name: "unset inside a 1 GiB container scales down",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("1073741824\n"),
			},
			Want: membudget.Setting{
				Bytes:  816 << 20,
				Source: membudget.SourceCgroup,
			},
		},
		{
			Name: "unset with an unlimited cgroup falls back to the default",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("max\n"),
			},
			Want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			Name: "unset without a cgroup file falls back to the default",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			Name: "GOMEMLIMIT in GiB",
			Args: args{
				requested: membudget.Requested{
					Value: "2GiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  2 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "GOMEMLIMIT in KiB",
			Args: args{
				requested: membudget.Requested{
					Value: "1638400KiB",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			Want: membudget.Setting{
				Bytes:  1600 << 20,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "GOMEMLIMIT equal to the container limit is allowed",
			Args: args{
				requested: membudget.Requested{
					Value: "2147483648B",
					Set:   true,
				},
				cgroup: membudgettest.CgroupFile("2147483648\n"),
			},
			Want: membudget.Setting{
				Bytes:  2 << 30,
				Source: membudget.SourceEnv,
			},
		},
		{
			Name: "unparsable cgroup file falls back to the default",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("garbage\n"),
			},
			Want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			Name: "zero cgroup limit falls back to the default",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("0\n"),
			},
			Want: membudget.Setting{
				Bytes:  1632 << 20,
				Source: membudget.SourceDefault,
			},
		},
		{
			Name: "huge cgroup limit does not overflow",
			Args: args{
				requested: membudget.Requested{},
				cgroup:    membudgettest.CgroupFile("9223372036854771712\n"),
			},
			Want: membudget.Setting{
				Bytes:  9223372036854771712 / 2048 * 1632,
				Source: membudget.SourceCgroup,
			},
		},
		{
			Name: "off disables the budget and is refused",
			Args: args{
				requested: membudget.Requested{
					Value: "off",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			WantErr: membudget.ErrMemoryLimitOff,
		},
		{
			Name: "unparsable value is refused",
			Args: args{
				requested: membudget.Requested{
					Value: "lots",
					Set:   true,
				},
				cgroup: membudgettest.NoCgroup,
			},
			WantErr: membudget.ErrMemoryLimitInvalid,
		},
		{
			Name: "limit above the container would be OOMKilled before GC reacts",
			Args: args{
				requested: membudget.Requested{
					Value: "3GiB",
					Set:   true,
				},
				cgroup: membudgettest.CgroupFile("2147483648\n"),
			},
			WantErr: membudget.ErrMemoryLimitContainer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			var applied int64
			got, err := membudget.Enforce(membudget.Process{
				Requested:  tt.Args.requested,
				ReadCgroup: tt.Args.cgroup,
				SetMemoryLimit: func(limit int64) int64 {
					applied = limit
					return limit
				},
			}, testPolicy, nil)
			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("Enforce = %v, want %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("limit (-want +got):\n%s", diff)
			}
			if applied != tt.Want.Bytes {
				t.Errorf("SetMemoryLimit got %d, want %d", applied, tt.Want.Bytes)
			}
		})
	}
}

func TestAPolicyWithoutAWholeMiBOfDefaultOrPodIsRefused(t *testing.T) {
	tests := []struct {
		Name    string
		Args    membudget.Policy
		WantErr error
	}{
		{
			Name: "zero default",
			Args: membudget.Policy{
				PodMemory: testPodMemory,
			},
			WantErr: membudget.ErrPolicyInvalid,
		},
		{
			Name: "default under one MiB",
			Args: membudget.Policy{
				Default:   size.MiB - 1,
				PodMemory: testPodMemory,
			},
			WantErr: membudget.ErrPolicyInvalid,
		},
		{
			Name: "default of exactly one MiB",
			Args: membudget.Policy{
				Default:   size.MiB,
				PodMemory: testPodMemory,
			},
			WantErr: nil,
		},
		{
			Name: "pod under one MiB",
			Args: membudget.Policy{
				Default:   testDefaultLimit,
				PodMemory: size.MiB - 1,
			},
			WantErr: membudget.ErrPolicyInvalid,
		},
		{
			Name: "pod of exactly one MiB",
			Args: membudget.Policy{
				Default:   testDefaultLimit,
				PodMemory: size.MiB,
			},
			WantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			_, err := membudget.Enforce(membudget.Process{
				ReadCgroup: membudgettest.CgroupFile("2147483648\n"),
				SetMemoryLimit: func(limit int64) int64 {
					return limit
				},
			}, tt.Args, nil)
			if !errors.Is(err, tt.WantErr) || (tt.WantErr == nil && err != nil) {
				t.Fatalf("Enforce = %v, want %v", err, tt.WantErr)
			}
		})
	}
}
