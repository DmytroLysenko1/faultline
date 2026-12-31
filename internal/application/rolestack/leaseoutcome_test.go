package rolestack_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

type leaseUnit struct {
	trigger chan struct{}
	quit    chan struct{}
	waits   bool
	sup     rolestack.Supervisor
}

func (u *leaseUnit) Start(_ context.Context, sup rolestack.Supervisor) error {
	u.sup, u.quit = sup, make(chan struct{})
	sup.Spawn("p0/lease", func() error {
		select {
		case <-u.trigger:
		case <-u.quit:
		}
		return rolestack.ErrLeaseGone
	})
	return nil
}

func (u *leaseUnit) Stop(ctx context.Context) error {
	close(u.quit)
	if !u.waits {
		return nil
	}
	_, err := u.sup.Wait(ctx, "p0/lease")
	return err
}

type triggersThenFails struct {
	trigger  chan struct{}
	startErr error
	stopErr  error
}

func (u *triggersThenFails) Start(context.Context, rolestack.Supervisor) error {
	return u.startErr
}

func (u *triggersThenFails) Stop(context.Context) error {
	if u.trigger != nil {
		close(u.trigger)
		time.Sleep(10 * time.Millisecond)
	}
	return u.stopErr
}

func leaseStack(lease *leaseUnit, top *triggersThenFails) *rolestack.Stack {
	return &rolestack.Stack{Layers: []rolestack.Layer{
		{
			Name:       "p0",
			Unit:       lease,
			Components: []string{"p0/lease"},
			StopBudget: time.Second,
		},
		{
			Name:       "c",
			Unit:       top,
			StopBudget: time.Second,
		},
	}}
}

func TestStartFailedThenALateLeaseLossIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		trigger := make(chan struct{})
		top := &triggersThenFails{
			trigger: trigger,
			startErr: &rolestack.StageError{
				Stage: "c/step",
				Err:   rolestack.ErrB,
			},
		}
		role := leaseStack(&leaseUnit{
			trigger: trigger,
		}, top)
		if code := <-rolestacktest.Launch(t, role, signal.Context, logs); code != 1 {
			t.Fatalf("code %d", code)
		}
		found := logtest.ErrorLines(t, logs)
		if len(found) != 1 || found[0]["msg"] != rolestack.EventStartFailed {
			t.Fatalf("errors %v\n%s", found, logs.String())
		}
		checkLeaseLine(t, logs, logtest.LevelWarn, true)
	})
}

func TestARuleTwoExitThenALateLeaseLossIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		trigger := make(chan struct{})
		role := leaseStack(&leaseUnit{
			trigger: trigger,
		}, &triggersThenFails{
			trigger: trigger,
		})
		unit := &exitsOnTrigger{
			trigger: make(chan struct{}),
		}
		close(unit.trigger)
		role.Layers = append(role.Layers, rolestack.Layer{
			Name:       "a",
			Unit:       unit,
			Components: []string{"a/run"},
			StopBudget: time.Second,
		})
		if code := <-rolestacktest.Launch(t, role, signal.Context, logs); code != 1 {
			t.Fatalf("code %d", code)
		}
		found := logtest.ErrorLines(t, logs)
		if len(found) != 1 || found[0]["msg"] != rolestack.EventComponentExit || found[0]["component"] != "a/run" {
			t.Fatalf("errors %v\n%s", found, logs.String())
		}
		checkLeaseLine(t, logs, logtest.LevelWarn, true)
	})
}

func TestADrainingRunWithALateLeaseLossLogsOneError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		trigger := make(chan struct{})
		role := leaseStack(&leaseUnit{
			trigger: trigger,
		}, &triggersThenFails{
			trigger: trigger,
			stopErr: rolestack.ErrC,
		})
		done := rolestacktest.Launch(t, role, signal.Context, logs)
		synctest.Wait()
		signal.Send()
		if code := <-done; code != 1 {
			t.Fatalf("code %d", code)
		}
		found := logtest.ErrorLines(t, logs)
		if len(found) != 1 || found[0]["msg"] != rolestack.EventLeaseLost {
			t.Fatalf("errors %v\n%s", found, logs.String())
		}
		failed := logs.Event(t, rolestack.EventStopFailed)
		if failed["level"] != logtest.LevelWarn || failed["followup"] != true {
			t.Fatalf("stop_failed %v", failed)
		}
		checkLeaseLine(t, logs, logtest.LevelError, false)
	})
}

func TestALeaseLossAndAStopFailureLogOneError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		role := leaseStack(&leaseUnit{
			waits: true,
		}, &triggersThenFails{
			stopErr: rolestack.ErrC,
		})
		done := rolestacktest.Launch(t, role, signal.Context, logs)
		synctest.Wait()
		signal.Send()
		if code := <-done; code != 1 {
			t.Fatalf("code %d", code)
		}
		found := logtest.ErrorLines(t, logs)
		if len(found) != 1 || found[0]["msg"] != rolestack.EventLeaseLost {
			t.Fatalf("errors %v\n%s", found, logs.String())
		}
		failed := logs.Event(t, rolestack.EventStopFailed)
		if failed["level"] != logtest.LevelWarn || failed["followup"] != true {
			t.Fatalf("stop_failed %v", failed)
		}
		checkLeaseLine(t, logs, logtest.LevelError, false)
		if got := logs.Event(t, rolestack.EventLeaseLost)["error"]; got != "p0: "+rolestack.ErrLeaseGone.Error() {
			t.Fatalf("lease.lost error %v", got)
		}
	})
}

type drainHold struct {
	release chan struct{}
}

func (h *drainHold) Start(context.Context, rolestack.Supervisor) error {
	return nil
}

func (h *drainHold) Stop(context.Context) error {
	<-h.release
	return nil
}

func TestALeaseLostWhileTheProcessorDrainsIsAStopFailureUntilTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		below := &drainHold{
			release: make(chan struct{}),
		}
		role := &rolestack.Stack{
			Layers: []rolestack.Layer{
				{
					Name:       "conn",
					Unit:       below,
					StopBudget: time.Minute,
				},
				{
					Name: "p0",
					Unit: &leaseUnit{
						waits: true,
					},
					Components: []string{"p0/lease"},
					StopBudget: time.Second,
				},
			},
		}
		done := rolestacktest.Launch(t, role, signal.Context, logs)
		synctest.Wait()
		signal.Send()
		synctest.Wait()

		logtest.AssertErrors(t, logs)
		logtest.AssertNoLine(t, logs, rolestack.EventComponentExit)
		difftest.Assert(t, "stop failed", "p0", logs.Event(t, rolestack.EventLayerStopFailed)["layer"])

		close(below.release)
		rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
		logtest.AssertErrors(t, logs, rolestack.EventLeaseLost)
		lost := lo.PickByKeys(logs.Event(t, rolestack.EventLeaseLost), []string{"stage", "partition"})
		wantLost := map[string]any{
			"stage":     rolestack.StageStopping,
			"partition": "p0",
		}
		difftest.Assert(t, "lease.lost", wantLost, lost)
		difftest.Assert(t, "stop_failed followup", true, logs.Event(t, rolestack.EventStopFailed)["followup"])
		logtest.AssertNoLine(t, logs, rolestack.EventComponentExit)
	})
}
