package rolestacktest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	TimelineFinalStats = "final_stats"
	Budget             = time.Second
	SettleTime         = 10 * time.Millisecond
)

type Exit int

const (
	ExitOnQuit Exit = iota
	ExitAtOnce
	ExitOnRelease
)

type Unit struct {
	Name  string
	Err   error
	Exit  Exit
	Delay time.Duration
}

type StartMode int

const (
	StartReturns StartMode = iota
	StartIgnoresTheSignal
	StartReturnsTheCause
)

type StopEntry struct {
	Err       error
	Remaining time.Duration
	At        time.Time
}

type Layer struct {
	Name         string
	Components   []string
	Budget       time.Duration
	Units        []Unit
	Starting     StartMode
	StartDelay   time.Duration
	StartErr     error
	OnStart      func()
	OnStop       func()
	StopErr      error
	StopHold     chan struct{}
	StopWaitsCtx bool
	WaitFor      []string
	WaitBudget   time.Duration
	events       *logtest.EventLog
	sup          rolestack.Supervisor
	Runs         atomic.Int32
	quit         chan struct{}
	quitOnce     sync.Once
	release      chan struct{}
	releaseOnce  sync.Once
	lock         sync.Mutex
	entry        StopEntry
}

func Stack(events *logtest.EventLog, layers ...*Layer) *rolestack.Stack {
	role := &rolestack.Stack{}
	for _, current := range layers {
		role.Layers = append(role.Layers, current.Build(events))
	}
	return role
}

func (f *Layer) Build(events *logtest.EventLog) rolestack.Layer {
	f.events = events
	f.quit = make(chan struct{})
	f.release = make(chan struct{})
	return rolestack.Layer{
		Name:       f.Name,
		Unit:       f,
		Components: f.declared(),
		StopBudget: f.StopBudget(),
	}
}

func (f *Layer) declared() []string {
	if f.Components != nil {
		return f.Components
	}
	return lo.Map(f.Units, func(current Unit, _ int) string {
		return current.Name
	})
}

func (f *Layer) StopBudget() time.Duration {
	if f.Budget == 0 {
		return Budget
	}
	return f.Budget
}

func (f *Layer) Start(ctx context.Context, sup rolestack.Supervisor) error {
	f.events.Add("start " + f.Name)
	f.sup = sup
	for _, current := range f.Units {
		sup.Spawn(current.Name, f.runOf(current))
	}
	if f.OnStart != nil {
		f.OnStart()
	}
	time.Sleep(f.StartDelay)
	return f.startResult(ctx)
}

func (f *Layer) startResult(ctx context.Context) error {
	if f.StartErr != nil {
		return f.StartErr
	}
	if f.Starting == StartReturns {
		return nil
	}
	<-ctx.Done()
	if f.Starting == StartIgnoresTheSignal {
		return nil
	}
	return fmt.Errorf("%s: %w", f.Name, context.Cause(ctx))
}

func (f *Layer) runOf(current Unit) func() error {
	return func() error {
		f.Runs.Add(1)
		f.awaitExit(current.Exit)
		time.Sleep(current.Delay)
		return current.Err
	}
}

func (f *Layer) awaitExit(exit Exit) {
	switch exit {
	case ExitOnQuit:
		<-f.quit
	case ExitOnRelease:
		<-f.release
	case ExitAtOnce:
	}
}

func (f *Layer) Free() {
	f.releaseOnce.Do(func() {
		close(f.release)
	})
}

func (f *Layer) Stop(ctx context.Context) error {
	f.events.Add("stop " + f.Name)
	f.noteEntry(ctx)
	f.quitOnce.Do(func() {
		close(f.quit)
	})
	if f.OnStop != nil {
		f.OnStop()
	}
	if f.StopHold != nil {
		<-f.StopHold
	}
	if f.StopWaitsCtx {
		<-ctx.Done()
	}
	return errors.Join(f.StopErr, f.awaitUnits(ctx))
}

func (f *Layer) noteEntry(ctx context.Context) {
	deadline, _ := ctx.Deadline()
	f.lock.Lock()
	defer f.lock.Unlock()
	f.entry = StopEntry{
		Err:       ctx.Err(),
		Remaining: time.Until(deadline),
		At:        time.Now(),
	}
}

func (f *Layer) Entered() StopEntry {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.entry
}

func (f *Layer) awaitUnits(ctx context.Context) error {
	failures := make([]error, 0, len(f.WaitFor))
	for _, name := range f.WaitFor {
		failures = append(failures, f.awaitUnit(ctx, name))
	}
	return errors.Join(failures...)
}

func (f *Layer) awaitUnit(ctx context.Context, name string) error {
	waitCtx, cancel := f.waitWindow(ctx)
	defer cancel()
	return ctxtime.AwaitExit(waitCtx, f.sup, name)
}

func (f *Layer) waitWindow(ctx context.Context) (context.Context, context.CancelFunc) {
	if f.WaitBudget == 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, f.WaitBudget)
}

func Launch(t *testing.T, role *rolestack.Stack, notify rolestack.Notify, logs *logtest.Buffer) <-chan rolestack.ExitCode {
	t.Helper()
	logger := logtest.Logger(logs)
	return Start(t, With(role, rolestack.NewLifecycle(logger), logger), notify)
}

func Start(t testing.TB, role *rolestack.Stack, notify rolestack.Notify) <-chan rolestack.ExitCode {
	t.Helper()
	done := make(chan rolestack.ExitCode, 1)
	var returned atomic.Bool
	go func() {
		defer returned.Store(true)
		done <- rolestack.Launch(t.Context(), notify, role)
	}()
	bound := stopBound(role)
	t.Cleanup(func() {
		t.Helper()
		waittest.EventuallyWithin(t, "the end of the role", bound, returned.Load)
	})
	return done
}

func stopBound(role *rolestack.Stack) time.Duration {
	return role.WorstStop() + Budget
}

func StoppedCode(t *testing.T, logs *logtest.Buffer) rolestack.ExitCode {
	t.Helper()
	for _, record := range logs.All(t, rolestack.EventState) {
		if record["state"] == string(rolestack.StateStopped) {
			code, _ := record["code"].(float64)
			return rolestack.ExitCode(code)
		}
	}
	t.Fatalf("no stopped line:\n%s", logs.String())
	return -1
}

func StopLines(t *testing.T, logs *logtest.Buffer) []string {
	t.Helper()
	stops := lo.Filter(logs.Records(t), func(record map[string]any, _ int) bool {
		return record["msg"] == rolestack.EventLayerStopped || record["msg"] == rolestack.EventLayerStopFailed
	})
	return lo.Map(stops, func(record map[string]any, _ int) string {
		return fmt.Sprintf("%s %s", strings.TrimPrefix(record["msg"].(string), "lifecycle."), record["layer"])
	})
}

func Timeline(t *testing.T, logs *logtest.Buffer) []string {
	t.Helper()
	var timeline []string
	for _, record := range logs.Records(t) {
		switch {
		case record["msg"] == rolestack.EventState:
			timeline = append(timeline, record["state"].(string))
		case record["msg"] == rolestack.EventPipelineStats && record["final"] == true:
			timeline = append(timeline, TimelineFinalStats)
		}
	}
	return timeline
}

func AssertCode(t *testing.T, got, want rolestack.ExitCode, logs *logtest.Buffer) {
	t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("code mismatch (-want +got):\n%s\n%s", diff, logs.String())
	}
	if diff := cmp.Diff(want, StoppedCode(t, logs)); diff != "" {
		t.Fatalf("stopped line code mismatch (-want +got):\n%s", diff)
	}
}

func SignalServed(t *testing.T, role *rolestack.Stack, logs *logtest.Buffer) rolestack.ExitCode {
	t.Helper()
	notify := signaltest.NewNotify()
	done := Launch(t, role, notify.Context, logs)
	synctest.Wait()
	notify.Send()
	return <-done
}

func With(role *rolestack.Stack, life *rolestack.Lifecycle, logger *slog.Logger) *rolestack.Stack {
	role.Life = life
	role.Clock = clock.System{}
	role.Logger = logger
	return role
}
