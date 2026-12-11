package partitiontest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

type Run struct {
	Logs   *logtest.Buffer
	Life   *rolestack.Lifecycle
	Stack  *rolestack.Stack
	Notify *signaltest.Notify
	Done   <-chan rolestack.ExitCode
}

func NewRun() *Run {
	logs := &logtest.Buffer{}
	return &Run{
		Logs:   logs,
		Life:   rolestack.NewLifecycle(logtest.Logger(logs)),
		Notify: signaltest.NewNotify(),
	}
}

func (r *Run) Launch(tb testing.TB, stack *rolestack.Stack) {
	tb.Helper()
	r.Stack = stack
	r.Done = rolestacktest.Start(tb, rolestacktest.With(stack, r.Life, logtest.Logger(r.Logs)), r.Notify.Context)
}

func (r *Run) StopCleanly(t *testing.T) {
	t.Helper()
	r.Notify.Send()
	rolestacktest.AssertCode(t, <-r.Done, rolestack.ExitOK, r.Logs)
}
