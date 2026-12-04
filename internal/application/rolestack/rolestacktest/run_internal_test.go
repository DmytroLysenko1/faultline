package rolestacktest

import (
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
)

const hungStopWait = 3 * time.Second

type fatalTB struct {
	testing.TB
	failure string
}

func (f *fatalTB) Helper() {}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

type waitResult struct {
	Failure string
	Waited  time.Duration
}

func waitOn(t *testing.T, wait func(running *Running)) waitResult {
	t.Helper()
	recorder := &fatalTB{
		TB: t,
	}
	running := &Running{
		Life:     rolestack.NewLifecycle(logtest.Logger(&logtest.Buffer{})),
		t:        recorder,
		stopWait: hungStopWait,
		notify:   signaltest.NewNotify(),
		done:     make(chan rolestack.ExitCode),
	}
	began := time.Now()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		wait(running)
	}()
	<-finished
	return waitResult{
		Failure: recorder.failure,
		Waited:  time.Since(began),
	}
}

func TestAWaitOnAHungStackFailsTheTestAtItsBound(t *testing.T) {
	tests := []struct {
		name string
		args func(running *Running)
		want waitResult
	}{
		{
			name: "never serves",
			args: func(running *Running) {
				running.awaitServing()
			},
			want: waitResult{
				Failure: fmt.Sprintf("the stack neither served nor ended within %v", ServeWait),
				Waited:  ServeWait,
			},
		},
		{
			name: "never stops",
			args: func(running *Running) {
				running.Stop()
			},
			want: waitResult{
				Failure: fmt.Sprintf("the stack did not stop within %v of the signal", hungStopWait),
				Waited:  hungStopWait,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				difftest.Assert(t, "failed wait", tt.want, waitOn(t, tt.args))
			})
		})
	}
}

func TestRunBoundsTheStopByTheWorstStopOfItsLayers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		layer := (&Layer{
			Name:   "a",
			Budget: time.Second,
		}).Build(&logtest.EventLog{})
		running := Run(t, logs, layer)
		difftest.Assert(t, "stop wait", layer.StopWithin()+Budget, running.stopWait)
		AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	})
}
