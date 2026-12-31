package rolestack_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

func checkLeaseLine(t *testing.T, logs *logtest.Buffer, level string, followup bool) {
	t.Helper()
	lines := logs.All(t, rolestack.EventLeaseLost)
	if len(lines) != 1 {
		t.Fatalf("lease.lost lines %d\n%s", len(lines), logs.String())
	}
	line := lines[0]
	text, _ := line["error"].(string)
	if line["level"] != level || (line["followup"] == true) != followup || line["partition"] != "p0" ||
		!strings.Contains(text, ownership.ErrLeaseLost.Error()) {
		t.Fatalf("lease.lost %v", line)
	}
}

func checkOneError(t *testing.T, logs *logtest.Buffer, msg string) {
	t.Helper()
	found := logtest.ErrorLines(t, logs)
	if len(found) != 1 || found[0]["msg"] != msg {
		t.Fatalf("errors %v\n%s", found, logs.String())
	}
}

type exitsThenLosesLease struct{}

func (exitsThenLosesLease) Start(ctx context.Context, sup rolestack.Supervisor) error {
	sup.Spawn("a/run", func() error { return rolestack.ErrA })
	<-ctx.Done()
	return rolestack.ErrStakeLease
}

func (exitsThenLosesLease) Stop(context.Context) error { return nil }

func TestAUnitExitThenAStakeLeaseLossLogsOneError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		role := &rolestack.Stack{Layers: []rolestack.Layer{
			{
				Name: "p0",
				Unit: &leaseUnit{
					waits: true,
				},
				Components: []string{"p0/lease"},
				StopBudget: time.Second,
			},
			{
				Name:       "a",
				Unit:       exitsThenLosesLease{},
				Components: []string{"a/run"},
				StopBudget: time.Second,
			},
		}}
		if code := <-rolestacktest.Launch(t, role, signal.Context, logs); code != 1 {
			t.Fatalf("code %d", code)
		}
		checkOneError(t, logs, rolestack.EventComponentExit)
		checkLeaseLine(t, logs, logtest.LevelWarn, true)
		if got := logs.Event(t, rolestack.EventLeaseLost)["stage"]; got != "p0/stake" {
			t.Fatalf("stage %v", got)
		}
	})
}

type exitsThenReleasesLease struct {
	lease chan struct{}
}

func (u *exitsThenReleasesLease) Start(ctx context.Context, sup rolestack.Supervisor) error {
	sup.Spawn("a/run", func() error { return rolestack.ErrA })
	<-ctx.Done()
	close(u.lease)
	time.Sleep(10 * time.Millisecond)
	return ctx.Err()
}

func (u *exitsThenReleasesLease) Stop(context.Context) error { return nil }

func TestALeaseExitAfterAUnitExitBeforeTheSnapshotIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		trigger := make(chan struct{})
		role := &rolestack.Stack{Layers: []rolestack.Layer{
			{
				Name: "p0",
				Unit: &leaseUnit{
					trigger: trigger,
				},
				Components: []string{"p0/lease"},
				StopBudget: time.Second,
			},
			{
				Name: "a",
				Unit: &exitsThenReleasesLease{
					lease: trigger,
				},
				Components: []string{"a/run"},
				StopBudget: time.Second,
			},
		}}
		if code := <-rolestacktest.Launch(t, role, signal.Context, logs); code != 1 {
			t.Fatalf("code %d", code)
		}
		checkOneError(t, logs, rolestack.EventComponentExit)
		checkLeaseLine(t, logs, logtest.LevelWarn, true)
		checkLeaseStage(t, logs, "a")
	})
}

func TestALeaseLostWhileDrainingIsCodeOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		trigger := make(chan struct{})
		role := leaseStack(&leaseUnit{
			trigger: trigger,
		}, &triggersThenFails{
			trigger: trigger,
		})
		done := rolestacktest.Launch(t, role, signal.Context, logs)
		synctest.Wait()
		signal.Send()
		if code := <-done; code != 1 {
			t.Fatalf("code %d\n%s", code, logs.String())
		}
		checkOneError(t, logs, rolestack.EventLeaseLost)
		checkLeaseLine(t, logs, logtest.LevelError, false)
		checkLeaseStage(t, logs, rolestack.StageStopping)
		if failed := logs.All(t, rolestack.EventStopFailed); len(failed) != 0 {
			t.Fatalf("stop_failed %v", failed)
		}
	})
}

type releasesInOrder struct {
	first  chan struct{}
	second chan struct{}
}

func (u *releasesInOrder) Start(context.Context, rolestack.Supervisor) error { return nil }

func (u *releasesInOrder) Stop(context.Context) error {
	close(u.first)
	time.Sleep(10 * time.Millisecond)
	close(u.second)
	time.Sleep(10 * time.Millisecond)
	return nil
}

func TestALateLeaseExitAfterALateUnitExitIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, signal := &logtest.Buffer{}, signaltest.NewNotify()
		lease, unit := make(chan struct{}), &exitsOnTrigger{
			trigger: make(chan struct{}),
		}
		role := &rolestack.Stack{Layers: []rolestack.Layer{
			{
				Name: "p0",
				Unit: &leaseUnit{
					trigger: lease,
				},
				Components: []string{"p0/lease"},
				StopBudget: time.Second,
			},
			{
				Name:       "a",
				Unit:       unit,
				Components: []string{"a/run"},
				StopBudget: time.Second,
			},
			{
				Name: "c",
				Unit: &releasesInOrder{
					first:  unit.trigger,
					second: lease,
				},
				StopBudget: time.Second,
			},
		}}
		done := rolestacktest.Launch(t, role, signal.Context, logs)
		synctest.Wait()
		signal.Send()
		if code := <-done; code != 1 {
			t.Fatalf("code %d", code)
		}
		checkOneError(t, logs, rolestack.EventComponentExit)
		checkLeaseLine(t, logs, logtest.LevelWarn, true)
		checkLeaseStage(t, logs, rolestack.StageStopping)
	})
}

func checkLeaseStage(t *testing.T, logs *logtest.Buffer, stage string) {
	t.Helper()
	if got := logs.Event(t, rolestack.EventLeaseLost)["stage"]; got != stage {
		t.Fatalf("lease.lost stage %v, want %s\n%s", got, stage, logs.String())
	}
}

type exitsOnTrigger struct {
	trigger chan struct{}
}

func (u *exitsOnTrigger) Start(_ context.Context, sup rolestack.Supervisor) error {
	sup.Spawn("a/run", func() error {
		<-u.trigger
		return rolestack.ErrA
	})
	return nil
}

func (u *exitsOnTrigger) Stop(context.Context) error { return nil }
