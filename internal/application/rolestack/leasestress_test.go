package rolestack

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

var (
	errOrderMoved     = errors.New("checkpoint moved")
	errOrderRestore   = errors.New("restore broken")
	errOrderStop      = errors.New("stop failed")
	errOrderStopLease = fmt.Errorf("final stake: %w", ownership.ErrLeaseLost)
)

const (
	startServes = iota
	startLosesTheStake
	startResumesOnCause
	startFailsRestore
	startModes
)

type orderPlan struct {
	unitExit   time.Duration
	leaseExit  time.Duration
	startMode  int
	startDelay time.Duration
	leaseStop  error
	topStop    error
	awaits     bool
	signal     time.Duration
}

type orderUnit struct {
	plan *orderPlan
	quit chan struct{}
}

func (u *orderUnit) Start(_ context.Context, sup Supervisor) error {
	u.quit = make(chan struct{})
	sup.Spawn("a/run", func() error {
		return exitAfter(u.plan.unitExit, u.quit, ErrA, nil)
	})
	return nil
}

func (u *orderUnit) Stop(context.Context) error {
	close(u.quit)
	return nil
}

func exitAfter(delay time.Duration, quit <-chan struct{}, err error, fired *atomic.Bool) error {
	if delay < 0 {
		<-quit
		return nil
	}
	select {
	case <-time.After(delay):
		if fired != nil {
			fired.Store(true)
		}
		return err
	case <-quit:
		return nil
	}
}

type orderPartition struct {
	plan    *orderPlan
	quit    chan struct{}
	sup     Supervisor
	visible *atomic.Bool
}

func (u *orderPartition) Start(ctx context.Context, sup Supervisor) error {
	u.sup, u.quit = sup, make(chan struct{})
	sup.Spawn("p0/lease", func() error { return exitAfter(u.plan.leaseExit, u.quit, ErrLeaseGone, u.visible) })
	switch u.plan.startMode {
	case startLosesTheStake:
		u.pause(ctx)
		u.visible.Store(true)
		return ErrStakeLease
	case startResumesOnCause:
		<-ctx.Done()
		cause := context.Cause(ctx)
		if errors.Is(cause, ownership.ErrLeaseLost) {
			u.visible.Store(true)
		}
		return &StageError{
			Stage: "p0/resume",
			Err:   errors.Join(errOrderMoved, cause),
		}
	case startFailsRestore:
		u.pause(ctx)
		return &StageError{
			Stage: "p0/restore",
			Err:   errOrderRestore,
		}
	}
	return nil
}

func (u *orderPartition) pause(ctx context.Context) {
	select {
	case <-time.After(u.plan.startDelay):
	case <-ctx.Done():
	}
}

func (u *orderPartition) Stop(ctx context.Context) error {
	close(u.quit)
	_, err := u.sup.Wait(ctx, "p0/lease")
	if errors.Is(u.plan.leaseStop, ownership.ErrLeaseLost) {
		u.visible.Store(true)
	}
	return errors.Join(u.plan.leaseStop, err)
}

type orderTop struct {
	plan *orderPlan
}

func (u *orderTop) Start(context.Context, Supervisor) error {
	return nil
}

func (u *orderTop) Stop(context.Context) error {
	return u.plan.topStop
}

type orderAwait struct{}

func (orderAwait) Start(ctx context.Context, _ Supervisor) error {
	<-ctx.Done()
	return &StageError{
		Stage: "journal/await_streams",
		Err:   fmt.Errorf("await streams: %w", context.Cause(ctx)),
	}
}

func (orderAwait) Stop(context.Context) error {
	return nil
}

func orderDelay(r *rand.Rand, never bool) time.Duration {
	if never && r.IntN(3) == 0 {
		return -1
	}
	return time.Duration(r.IntN(1500)) * time.Microsecond
}

func orderPlanOf(r *rand.Rand) *orderPlan {
	stops := []error{nil, errOrderStop, errOrderStopLease}
	return &orderPlan{
		unitExit:   orderDelay(r, true),
		leaseExit:  orderDelay(r, true),
		startMode:  r.IntN(startModes),
		startDelay: orderDelay(r, false),
		leaseStop:  stops[r.IntN(3)],
		topStop:    stops[r.IntN(2)],
		awaits:     r.IntN(2) == 0,
		signal:     orderDelay(r, false) + time.Duration(r.IntN(2))*time.Millisecond,
	}
}

func orderStack(plan *orderPlan, visible *atomic.Bool) *Stack {
	layers := []Layer{
		{
			Name: "a",
			Unit: &orderUnit{
				plan: plan,
			},
			Components: []string{"a/run"},
			StopBudget: time.Second,
		},
		{Name: "p0", Unit: &orderPartition{
			plan:    plan,
			visible: visible,
		}, Components: []string{"p0/lease"},
			StopBudget: time.Second},
		{
			Name: "c",
			Unit: &orderTop{
				plan: plan,
			},
			StopBudget: time.Second,
		},
	}
	if plan.awaits {
		layers = append(layers, Layer{
			Name:       "journal",
			Unit:       orderAwait{},
			StopBudget: time.Second,
		})
	}
	return &Stack{
		Layers: layers,
	}
}

func orderProblem(code ExitCode, visible bool, logs *logtest.Buffer, t *testing.T) string {
	problem := ""
	if errs := logtest.ErrorLines(t, logs); ExitCode(len(errs)) != min(code, 1) {
		problem += fmt.Sprintf(" errors=%d code=%d", len(errs), code)
	}
	lines := logs.All(t, EventLeaseLost)
	if visible != (len(lines) == 1) || len(lines) > 1 {
		problem += fmt.Sprintf(" lease.lost=%d visible=%v", len(lines), visible)
	}
	for _, line := range lines {
		if line["partition"] != "p0" || line["stage"] == "" ||
			!strings.Contains(fmt.Sprint(line["error"]), ownership.ErrLeaseLost.Error()) {
			problem += fmt.Sprintf(" attrs %v", line)
		}
	}
	return problem
}

func TestOneErrorAndOneLeaseLineInEveryOrder(t *testing.T) {
	forEachScheduler(t, func(t *testing.T) {
		const runs = 6000
		bad := 0
		for run := range runs {
			if problem := orderRun(t, run); problem != "" {
				bad++
				t.Logf("run %d:%s", run, problem)
			}
		}
		if bad > 0 {
			t.Errorf("%d of %d runs broke one Error per run or one lease.lost line", bad, runs)
		}
	})
}

func orderRun(t *testing.T, run int) string {
	plan := orderPlanOf(rand.New(rand.NewPCG(uint64(run), 15)))
	var visible atomic.Bool
	var signaller sync.WaitGroup
	logs := &logtest.Buffer{}
	signal := signaltest.NewNotify()
	signaller.Go(func() {
		time.Sleep(plan.signal)
		signal.Send()
	})
	logger := logtest.Logger(logs)
	role := orderStack(plan, &visible)
	role.Life = NewLifecycle(logger)
	role.Clock = clock.System{}
	role.Logger = logger
	code := Launch(t.Context(), signal.Context, role)
	signaller.Wait()
	problem := orderProblem(code, visible.Load(), logs, t)
	if problem == "" {
		return ""
	}
	return fmt.Sprintf(" %+v:%s\n%s", *plan, problem, logs.String())
}

func forEachScheduler(t *testing.T, check func(t *testing.T)) {
	for _, procs := range []int{runtime.GOMAXPROCS(0), 1} {
		t.Run(fmt.Sprintf("GOMAXPROCS=%d", procs), func(t *testing.T) {
			previous := runtime.GOMAXPROCS(procs)
			t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
			check(t)
		})
	}
}

func TestTheFirstLeaseExitIsKept(t *testing.T) {
	logs := &logtest.Buffer{}
	_, fail := context.WithCancelCause(t.Context())
	sup := newSupervisor(fail, logtest.Logger(logs))
	checkpointLost := fmt.Errorf("sweep: %w", ownership.ErrLeaseLost)
	sup.spawn("p0/lease", func() error { return ErrLeaseGone })
	<-sup.units["p0/lease"].done
	sup.spawn("p0/checkpoint", func() error { return checkpointLost })
	<-sup.units["p0/checkpoint"].done
	kept := sup.lostLease()
	exit, found := errors.AsType[*UnitExitError](kept.err)
	if !found || exit.Component != "p0/lease" || !kept.beforeSnapshot {
		t.Fatalf("kept %+v", kept)
	}
}
