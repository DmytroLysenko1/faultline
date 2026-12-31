package rolestacktest_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const slowStop = 500 * time.Millisecond

func TestATestThatLeavesItsRoleRunningEndsAfterTheRole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		t.Cleanup(func() {
			difftest.Assert(t, "exit code at the end of the test", rolestack.ExitOK, rolestacktest.StoppedCode(t, logs))
		})
		role := rolestacktest.Stack(&logtest.EventLog{}, &rolestacktest.Layer{
			Name: "a",
			Units: []rolestacktest.Unit{
				{
					Name:  "a/run",
					Delay: slowStop,
				},
			},
			WaitFor: []string{"a/run"},
		})
		rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		synctest.Wait()
	})
}
