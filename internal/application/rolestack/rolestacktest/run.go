package rolestacktest

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	servingPoll = 5 * time.Millisecond
	ServeWait   = 30 * time.Second
)

type Running struct {
	Life     *rolestack.Lifecycle
	Ended    bool
	Code     rolestack.ExitCode
	t        testing.TB
	stopWait time.Duration
	notify   *signaltest.Notify
	done     <-chan rolestack.ExitCode
}

func Run(t testing.TB, logs *logtest.Buffer, layers ...rolestack.Layer) *Running {
	t.Helper()
	logger := logtest.Logger(logs)
	life := rolestack.NewLifecycle(logger)
	notify := signaltest.NewNotify()
	role := &rolestack.Stack{
		Layers: layers,
	}
	running := &Running{
		Life:     life,
		t:        t,
		stopWait: role.WorstStop() + Budget,
		notify:   notify,
		done:     Start(t, With(role, life, logger), notify.Context),
	}
	running.awaitServing()
	return running
}

func (r *Running) awaitServing() {
	r.t.Helper()
	poll := time.NewTicker(servingPoll)
	defer poll.Stop()
	deadline := time.NewTimer(ServeWait)
	defer deadline.Stop()
	for !r.Life.Served() {
		select {
		case code := <-r.done:
			r.Ended, r.Code = true, code
			return
		case <-poll.C:
		case <-deadline.C:
			r.t.Fatalf("the stack neither served nor ended within %v", ServeWait)
		}
	}
}

func (r *Running) Stop() rolestack.ExitCode {
	r.t.Helper()
	if r.Ended {
		return r.Code
	}
	r.notify.Send()
	deadline := time.NewTimer(r.stopWait)
	defer deadline.Stop()
	select {
	case code := <-r.done:
		r.Ended, r.Code = true, code
	case <-deadline.C:
		r.t.Fatalf("the stack did not stop within %v of the signal", r.stopWait)
	}
	return r.Code
}
