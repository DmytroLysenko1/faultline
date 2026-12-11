package rolestack_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	policyDefault = 512 * size.MiB
	policyPod     = 1024 * size.MiB
	offLimit      = "off"
)

func TestTheStackLogsTheMemoryLimitItSetsAndNothingWhenItRefuses(t *testing.T) {
	type want struct {
		Set   []int64
		Lines []map[string]any
	}
	tests := []struct {
		name    string
		args    membudget.Requested
		want    want
		wantErr error
	}{
		{
			name: "the default limit",
			want: want{
				Set: []int64{policyDefault},
				Lines: []map[string]any{
					{
						"bytes":  float64(policyDefault),
						"source": string(membudget.SourceDefault),
					},
				},
			},
		},
		{
			name: "a disabled limit",
			args: membudget.Requested{
				Value: offLimit,
				Set:   true,
			},
			wantErr: membudget.ErrMemoryLimitOff,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			var set []int64
			role := &rolestack.Stack{
				Logger: logtest.Logger(logs),
			}

			err := role.EnforceMemory(membudget.Process{
				Requested:  tt.args,
				ReadCgroup: membudgettest.NoCgroup,
				SetMemoryLimit: func(limit int64) int64 {
					set = append(set, limit)
					return limit
				},
			}, membudget.Policy{
				Default:   policyDefault,
				PodMemory: policyPod,
			})

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("EnforceMemory = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "limit and lines", tt.want, want{
				Set:   set,
				Lines: logtest.Picked(logs.All(t, rolestack.EventMemoryLimit), "bytes", "source"),
			})
		})
	}
}
