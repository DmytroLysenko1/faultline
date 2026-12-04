package rolestack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const (
	stressRuns       = 2000
	concurrentRuns   = 1000
	raceJitters      = 8
	branchDecide     = "decide"
	branchLate       = "late"
	decisionPause    = 20 * time.Millisecond
	shortWait        = 100 * time.Millisecond
	lateLineInterval = time.Millisecond
)

type supervision struct {
	sup    *supervisor
	failed <-chan struct{}
	cause  func() error
	logs   *logtest.Buffer
}

const waitAttempts = 200

func newTestSupervisor(t *testing.T) supervision {
	t.Helper()
	logs := &logtest.Buffer{}
	startCtx, failStart := context.WithCancelCause(t.Context())
	t.Cleanup(func() {
		failStart(nil)
	})
	return supervision{
		sup:    newSupervisor(failStart, logtest.Logger(logs)),
		failed: startCtx.Done(),
		cause: func() error {
			return context.Cause(startCtx)
		},
		logs: logs,
	}
}

func exitNow(sup *supervisor, name string, err error) {
	sup.spawn(name, func() error {
		return err
	})
	synctest.Wait()
}

func spawnGated(sup *supervisor, name string, gate <-chan struct{}, err error) {
	sup.spawn(name, func() error {
		<-gate
		return err
	})
}

func decided(sup *supervisor, level slog.Level) error {
	var seen error
	sup.snapshot(func(unit error) Outcome {
		seen = unit
		return Outcome{
			Level: level,
		}
	})
	return seen
}

func TestUnknownNamesAreNoOps(t *testing.T) {
	under := newTestSupervisor(t)
	under.sup.stopping("missing")
	exited, err := under.sup.wait(t.Context(), "missing")
	if !exited || err != nil {
		t.Fatalf("wait(missing) = (%v, %v), want (true, nil)", exited, err)
	}
	if err := under.sup.outlived(t.Context(), "missing"); err != nil {
		t.Fatalf("outlived(missing) = %v, want nil", err)
	}
	if seen := decided(under.sup, slog.LevelInfo); seen != nil {
		t.Fatalf("decide saw %v, want nil", seen)
	}
}

func TestOnlyTheFirstUnexpectedExitIsAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		exitNow(under.sup, "a", ErrA)
		exitNow(under.sup, "b", ErrB)
		want := []map[string]any{
			{
				"level":     logtest.LevelError,
				"component": "a",
			},
			{
				"level":     logtest.LevelWarn,
				"component": "b",
				"followup":  true,
			},
		}
		got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "followup")
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
		}
		cause := under.cause()
		exit, found := errors.AsType[*UnitExitError](cause)
		if !found || exit.Component != "a" || !errors.Is(cause, ErrA) {
			t.Fatalf("start cause = %v, want the exit of a", cause)
		}
	})
}

func TestALostLeaseExitIsLeftToTheOutcome(t *testing.T) {
	lost := fmt.Errorf("renew: %w", ownership.ErrLeaseLost)
	tests := []struct {
		Name string
		Args []string
		Want []map[string]any
	}{
		{
			Name: "the lease exit alone logs no error",
			Args: []string{
				"p0/lease",
			},
			Want: []map[string]any{
				{
					"level":     logtest.LevelWarn,
					"component": "p0/lease",
					"followup":  true,
				},
			},
		},
		{
			Name: "an exit after the lease exit is a followup",
			Args: []string{
				"p0/lease",
				"b",
			},
			Want: []map[string]any{
				{
					"level":     logtest.LevelWarn,
					"component": "p0/lease",
					"followup":  true,
				},
				{
					"level":     logtest.LevelWarn,
					"component": "b",
					"followup":  true,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				under := newTestSupervisor(t)
				exitNow(under.sup, tt.Args[0], lost)
				for _, name := range tt.Args[1:] {
					exitNow(under.sup, name, ErrB)
				}
				got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "followup")
				if diff := cmp.Diff(tt.Want, got); diff != "" {
					t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
				}
				if found := logtest.ErrorLines(t, under.logs); len(found) != 0 {
					t.Errorf("error lines = %v, want none", found)
				}
				if !under.sup.incidentOpened() {
					t.Error("the lease exit opened no incident")
				}
				if seen := decided(under.sup, slog.LevelInfo); !errors.Is(seen, ownership.ErrLeaseLost) {
					t.Errorf("decide saw %v, want the lost lease", seen)
				}
			})
		})
	}
}

func TestANilExitBeforeStoppingIsUnexpected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		exitNow(under.sup, "a", nil)
		cause := under.cause()
		if !errors.Is(cause, ErrUnexpectedExit) {
			t.Fatalf("start cause = %v, want %v", cause, ErrUnexpectedExit)
		}
		if got, want := cause.Error(), "a: component exited unexpectedly"; got != want {
			t.Errorf("start cause = %q, want %q", got, want)
		}
	})
}

func TestAnErrorAfterStoppingIsAStopFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		gate := make(chan struct{})
		spawnGated(under.sup, "a", gate, ErrA)
		under.sup.stopping("a")
		close(gate)
		for attempt := range 2 {
			exited, err := under.sup.wait(t.Context(), "a")
			if !exited || !errors.Is(err, ErrA) {
				t.Fatalf("wait %d = (%v, %v), want (true, %v)", attempt, exited, err, ErrA)
			}
		}
		if seen := decided(under.sup, slog.LevelInfo); seen != nil {
			t.Errorf("decide saw %v, want nil", seen)
		}
		if late := under.sup.late(); late != nil {
			t.Errorf("late = %v, want nil", late)
		}
		if exits := under.logs.All(t, EventComponentExit); len(exits) != 0 {
			t.Errorf("component_exit lines = %v, want none", exits)
		}
	})
}

func TestAnExitBeforeStoppingIsLeftToTheOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		exitNow(under.sup, "a", ErrA)
		under.sup.stopping("a")
		exited, err := under.sup.wait(t.Context(), "a")
		if !exited || err != nil {
			t.Fatalf("wait = (%v, %v), want (true, nil)", exited, err)
		}
		if err := under.sup.outlived(t.Context(), "a"); err != nil {
			t.Fatalf("outlived = %v, want nil", err)
		}
		if seen := decided(under.sup, slog.LevelInfo); !errors.Is(seen, ErrA) {
			t.Errorf("decide saw %v, want %v", seen, ErrA)
		}
	})
}

type outlivedUnit struct {
	Name  string
	Err   error
	Hangs bool
}

type outlivedArgs struct {
	Units   []outlivedUnit
	Claimed bool
}

type outlivedWant struct {
	Text    string
	Is      []error
	Elapsed time.Duration
}

func TestOutlivedReportsWhatWaitDidNotClaim(t *testing.T) {
	tests := []struct {
		Name string
		Args outlivedArgs
		Want outlivedWant
	}{
		{
			Name: "an exit error the layer waited for is not reported again",
			Args: outlivedArgs{
				Units: []outlivedUnit{
					{
						Name: "a",
						Err:  ErrA,
					},
				},
				Claimed: true,
			},
		},
		{
			Name: "an exit error the layer did not wait for is named",
			Args: outlivedArgs{
				Units: []outlivedUnit{
					{
						Name: "a",
						Err:  ErrA,
					},
				},
			},
			Want: outlivedWant{
				Text: "a: a failed",
				Is:   []error{ErrA},
			},
		},
		{
			Name: "a unit that never exits outlives the stop at its deadline",
			Args: outlivedArgs{
				Units: []outlivedUnit{
					{
						Name:  "a",
						Hangs: true,
					},
				},
			},
			Want: outlivedWant{
				Text:    "a: " + errComponentOutlivedStop.Error(),
				Is:      []error{errComponentOutlivedStop},
				Elapsed: testBudget,
			},
		},
		{
			Name: "a clean exit is no failure",
			Args: outlivedArgs{
				Units: []outlivedUnit{{
					Name: "a",
				}},
			},
		},
		{
			Name: "every unclaimed exit error is named",
			Args: outlivedArgs{
				Units: []outlivedUnit{
					{
						Name: "a",
						Err:  ErrA,
					},
					{
						Name: "b",
						Err:  ErrB,
					},
				},
			},
			Want: outlivedWant{
				Text: "a: a failed\nb: b failed",
				Is:   []error{ErrA, ErrB},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got, err := outlivedAfter(t, tt.Args)
				for _, target := range tt.Want.Is {
					if !errors.Is(err, target) {
						t.Errorf("outlived = %v, want it to carry %v", err, target)
					}
				}
				if diff := cmp.Diff(tt.Want.Text, errorText(err)); diff != "" {
					t.Errorf("outlived text mismatch (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tt.Want.Elapsed, got); diff != "" {
					t.Errorf("outlived elapsed mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func outlivedAfter(t *testing.T, args outlivedArgs) (time.Duration, error) {
	t.Helper()
	under := newTestSupervisor(t)
	gate, hold := make(chan struct{}), make(chan struct{})
	names := make([]string, 0, len(args.Units))
	for _, current := range args.Units {
		names = append(names, current.Name)
		spawnGated(under.sup, current.Name, gateOf(current, gate, hold), current.Err)
	}
	under.sup.stopping(names...)
	close(gate)
	synctest.Wait()
	claimAll(t, under.sup, args.Claimed, names)
	ctx, cancel := context.WithTimeout(t.Context(), testBudget)
	defer cancel()
	began := time.Now()
	err := under.sup.outlived(ctx, names...)
	elapsed := time.Since(began)
	close(hold)
	synctest.Wait()
	return elapsed, err
}

func gateOf(current outlivedUnit, gate, hold chan struct{}) chan struct{} {
	if current.Hangs {
		return hold
	}
	return gate
}

func claimAll(t *testing.T, sup *supervisor, claimed bool, names []string) {
	t.Helper()
	if !claimed {
		return
	}
	for _, name := range names {
		if exited, _ := sup.wait(t.Context(), name); !exited {
			t.Fatalf("wait(%s) found no exit", name)
		}
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestATakenNameIsADuplicateExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		gate := make(chan struct{})
		spawnGated(under.sup, "a", gate, nil)
		var secondRan atomic.Bool
		under.sup.spawn("a", func() error {
			secondRan.Store(true)
			return nil
		})
		synctest.Wait()
		if secondRan.Load() {
			t.Fatal("the duplicate run started")
		}
		if cause := under.cause(); !errors.Is(cause, errDuplicateComponent) {
			t.Fatalf("start cause = %v, want %v", cause, errDuplicateComponent)
		}
		under.sup.stopping("a")
		close(gate)
		if exited, err := under.sup.wait(t.Context(), "a"); !exited || err != nil {
			t.Fatalf("wait = (%v, %v), want (true, nil)", exited, err)
		}
		want := []map[string]any{
			{"level": logtest.LevelError, "component": "a", "error": "a: component exited unexpectedly: " +
				errDuplicateComponent.Error()},
		}
		got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "error")
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestAnUndeclaredSpawnLeavesTheNameFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		var undeclaredRan atomic.Bool
		layerSupervisor{
			sup:        under.sup,
			layer:      "a",
			components: []string{"a/run"},
		}.Spawn("z/run", func() error {
			undeclaredRan.Store(true)
			return nil
		})
		ran, quit := make(chan struct{}), make(chan struct{})
		layerSupervisor{
			sup:        under.sup,
			layer:      "z",
			components: []string{"z/run"},
		}.Spawn("z/run", func() error {
			close(ran)
			<-quit
			return ErrZ
		})
		synctest.Wait()
		if undeclaredRan.Load() {
			t.Fatal("the undeclared run started")
		}
		select {
		case <-ran:
		default:
			t.Fatal("the declared z/run did not start")
		}
		under.sup.stopping("z/run")
		close(quit)
		if exited, err := under.sup.wait(t.Context(), "z/run"); !exited || !errors.Is(err, ErrZ) {
			t.Fatalf("wait = (%v, %v), want (true, %v)", exited, err, ErrZ)
		}
		want := []string{
			"z/run: component exited unexpectedly: layer a: " + errUndeclaredComponent.Error(),
		}
		got := errorTexts(under.logs.All(t, EventComponentExit))
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("component_exit errors mismatch (-want +got):\n%s", diff)
		}
	})
}

func errorTexts(records []map[string]any) []string {
	texts := make([]string, 0, len(records))
	for _, record := range records {
		text, _ := record["error"].(string)
		texts = append(texts, text)
	}
	return texts
}

type firstExitWant struct {
	Now  bool
	Late bool
}

func TestTheFirstExitIsSeenEitherNowOrLate(t *testing.T) {
	tests := []struct {
		Name string
		Args bool
		Want firstExitWant
	}{
		{
			Name: "exits before the snapshot reach the outcome",
			Args: false,
			Want: firstExitWant{
				Now: true,
			},
		},
		{
			Name: "exits after the snapshot are late",
			Args: true,
			Want: firstExitWant{
				Late: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				under := newTestSupervisor(t)
				now, late := firstExitSeen(under.sup, tt.Args)
				assertOnlyTheFirst(t, "decide", now, tt.Want.Now)
				assertOnlyTheFirst(t, "late", late, tt.Want.Late)
				want := []map[string]any{
					{
						"level":     logtest.LevelError,
						"component": "a",
					},
					{
						"level":     logtest.LevelWarn,
						"component": "b",
						"followup":  true,
					},
				}
				got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "followup")
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func assertOnlyTheFirst(t *testing.T, side string, err error, seen bool) {
	t.Helper()
	if !seen {
		if err != nil {
			t.Errorf("%s = %v, want nil", side, err)
		}
		return
	}
	if !errors.Is(err, ErrA) || errors.Is(err, ErrB) {
		t.Errorf("%s = %v, want only %v", side, err, ErrA)
	}
}

func firstExitSeen(sup *supervisor, snapshotFirst bool) (error, error) {
	var now error
	if snapshotFirst {
		now = decided(sup, slog.LevelInfo)
	}
	exitNow(sup, "a", ErrA)
	exitNow(sup, "b", ErrB)
	if !snapshotFirst {
		now = decided(sup, slog.LevelInfo)
	}
	return now, sup.late()
}

func TestTheFirstExitRacingTheSnapshotIsSeenOnce(t *testing.T) {
	branches := map[string]int{}
	for run := range concurrentRuns {
		seen, late := raceTheSnapshot(t, run%raceJitters)
		if (seen != nil) == (late != nil) {
			t.Fatalf("run %d: decide saw %v and late is %v, want exactly one", run, seen, late)
		}
		branches[branchOf(seen)]++
	}
	if branches[branchDecide] == 0 || branches[branchLate] == 0 {
		t.Errorf("branches = %v, want both %s and %s hit", branches, branchDecide, branchLate)
	}
}

func raceTheSnapshot(t *testing.T, jitter int) (error, error) {
	t.Helper()
	under := newTestSupervisor(t)
	gate := make(chan struct{})
	spawnGated(under.sup, "a", gate, ErrA)
	close(gate)
	for range jitter {
		runtime.Gosched()
	}
	seen := decided(under.sup, slog.LevelInfo)
	if exited, _ := under.sup.wait(t.Context(), "a"); !exited {
		t.Fatal("a did not exit")
	}
	return seen, under.sup.late()
}

func branchOf(seen error) string {
	if seen != nil {
		return branchDecide
	}
	return branchLate
}

func TestAnExitAfterAnErrorOutcomeIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		if seen := decided(under.sup, slog.LevelError); seen != nil {
			t.Fatalf("decide saw %v before any exit", seen)
		}
		exitNow(under.sup, "a", ErrA)
		want := []map[string]any{
			{
				"level":     logtest.LevelWarn,
				"component": "a",
				"followup":  true,
			},
		}
		got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "followup")
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
		}
		if found := logtest.ErrorLines(t, under.logs); len(found) != 0 {
			t.Errorf("error lines = %v, want none", found)
		}
		if late := under.sup.late(); !errors.Is(late, ErrA) {
			t.Errorf("late = %v, want %v", late, ErrA)
		}
	})
}

func TestAnExitWhileTheOutcomeIsDecidedIsAFollowup(t *testing.T) {
	under := newTestSupervisor(t)
	gate := make(chan struct{})
	spawnGated(under.sup, "x/run", gate, ErrX)
	outcome := under.sup.snapshot(func(unit error) Outcome {
		close(gate)
		time.Sleep(decisionPause)
		return Classify(nil, &Observed{
			Err: &StageError{
				Stage: "c/step",
				Err:   ErrC,
			},
			Stage: "c",
			Unit:  unit,
		})
	})
	<-under.failed
	if outcome.Level != slog.LevelError {
		t.Fatalf("outcome level = %v, want %v", outcome.Level, slog.LevelError)
	}
	want := []map[string]any{
		{
			"level":     logtest.LevelWarn,
			"component": "x/run",
			"followup":  true,
		},
	}
	got := logtest.Picked(under.logs.All(t, EventComponentExit), "level", "component", "followup")
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("component_exit lines mismatch (-want +got):\n%s", diff)
	}
	if late := under.sup.late(); !errors.Is(late, ErrX) {
		t.Errorf("late = %v, want %v", late, ErrX)
	}
}

func TestSupervisorWaitPrefersAnExitOverAnExpiredDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		gate := make(chan struct{})
		spawnGated(under.sup, "a", gate, nil)
		under.sup.stopping("a")
		close(gate)
		synctest.Wait()
		expired, cancel := context.WithCancel(t.Context())
		cancel()
		for attempt := range waitAttempts {
			if exited, _ := under.sup.wait(expired, "a"); !exited {
				t.Fatalf("attempt %d: wait reported a unit that already exited as stuck", attempt)
			}
		}
	})
}

func TestWaitGivesUpAtItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		under := newTestSupervisor(t)
		gate := make(chan struct{})
		spawnGated(under.sup, "a", gate, nil)
		under.sup.stopping("a")
		ctx, cancel := context.WithTimeout(t.Context(), shortWait)
		defer cancel()
		began := time.Now()
		exited, err := under.sup.wait(ctx, "a")
		elapsed := time.Since(began)
		close(gate)
		synctest.Wait()
		if exited || err != nil {
			t.Fatalf("wait = (%v, %v), want (false, nil)", exited, err)
		}
		if diff := cmp.Diff(shortWait, elapsed); diff != "" {
			t.Errorf("wait gave up after (-want +got):\n%s", diff)
		}
	})
}
