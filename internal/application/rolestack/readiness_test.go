package rolestack_test

import (
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

type readyProbe struct {
	ready atomic.Bool
	calls atomic.Int32
}

func (p *readyProbe) hook() bool {
	p.calls.Add(1)
	return p.ready.Load()
}

type readyArgs struct {
	state rolestack.State
	ready bool
}

type readyWant struct {
	ready bool
	calls int32
}

func TestReadinessLoadsTheStateFirst(t *testing.T) {
	tests := []struct {
		name string
		args readyArgs
		want readyWant
	}{
		{
			name: "starting: not ready, no hook asked",
			args: readyArgs{
				state: rolestack.StateStarting,
				ready: true,
			},
		},
		{
			name: "draining: not ready, no hook asked",
			args: readyArgs{
				state: rolestack.StateDraining,
				ready: true,
			},
		},
		{
			name: "serving with a ready layer",
			args: readyArgs{
				state: rolestack.StateServing,
				ready: true,
			},
			want: readyWant{
				ready: true,
				calls: 1,
			},
		},
		{
			name: "serving with a layer that is not ready",
			args: readyArgs{
				state: rolestack.StateServing,
			},
			want: readyWant{
				calls: 1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			life := rolestack.NewLifecycle(logtest.Logger(&logtest.Buffer{}))
			probe := &readyProbe{}
			probe.ready.Store(tt.args.ready)
			layers := []rolestack.Layer{
				{
					Name: "no hook",
				},
				{
					Name:  "hooked",
					Ready: probe.hook,
				},
			}
			life.Transition(tt.args.state, rolestack.ReasonStarted)
			role := &rolestack.Stack{
				Life: life,
			}
			ready := role.Readiness()
			role.Layers = layers

			got := ready()

			difftest.Assert(t, "ready", tt.want.ready, got)
			difftest.Assert(t, "hook calls", tt.want.calls, probe.calls.Load())
		})
	}
}
