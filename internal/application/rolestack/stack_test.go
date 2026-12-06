package rolestack_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	signalOrderRuns  = 500
	signalOrderPause = 20 * time.Microsecond
	abandonedStep    = 100 * time.Millisecond
	lateUnitExit     = 150 * time.Millisecond
	rollbackBudget   = 2 * time.Second
	signalLogDelay   = time.Second
)

func TestAServedStackStopsInReverseOnASignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		role := rolestacktest.Stack(
			events,
			&rolestacktest.Layer{
				Name: "a",
			},
			&rolestacktest.Layer{
				Name: "b",
			},
			&rolestacktest.Layer{
				Name: "c",
			},
		)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		synctest.Wait()
		difftest.Assert(t, "events", []string{"start a", "start b", "start c", "stop c", "stop b", "stop a"}, events.List())
		difftest.Assert(t, "timeline", []string{"starting", "serving", "draining", "stopped"}, rolestacktest.Timeline(t, logs))
		reasons := []map[string]any{
			{
				"state":  string(rolestack.StateStarting),
				"reason": rolestack.ReasonLaunched,
			},
			{
				"state":  string(rolestack.StateServing),
				"reason": rolestack.ReasonStarted,
			},
			{
				"state":  string(rolestack.StateDraining),
				"reason": rolestack.ReasonSignal,
			},
			{
				"state":  string(rolestack.StateStopped),
				"reason": rolestack.ReasonShutdown,
			},
		}
		difftest.Assert(t, "state reasons", reasons, logtest.Picked(logs.All(t, rolestack.EventState), "state", "reason"))
		difftest.Assert(t, "stop lines", []string{"layer_stopped c", "layer_stopped b", "layer_stopped a"},
			rolestacktest.StopLines(t, logs))
		difftest.Assert(t, "signal lines", []map[string]any{{
			"level": logtest.LevelInfo,
		}},
			logtest.Picked(logs.All(t, rolestack.EventSignal), "level", "state"))
		logtest.AssertErrors(t, logs)
	})
}

func TestAFailedLayerIsStoppedWithTheStartedOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		role := rolestacktest.Stack(events,
			&rolestacktest.Layer{
				Name: "a",
			},
			&rolestacktest.Layer{
				Name: "b",
				StartErr: &rolestack.StageError{
					Stage: "b/step",
					Err:   rolestack.ErrB,
				},
			},
			&rolestacktest.Layer{
				Name: "c",
			},
		)
		notify := signaltest.NewNotify()
		rolestacktest.AssertCode(t, <-rolestacktest.Launch(t, role, notify.Context, logs), rolestack.ExitFailure, logs)
		difftest.Assert(t, "signals unregistered", true, notify.Stops.Load() > 0)
		difftest.Assert(t, "events", []string{"start a", "start b", "stop b", "stop a"}, events.List())
		difftest.Assert(t, "timeline", []string{"starting", "aborting", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "start_failed lines", []map[string]any{{
			"level": logtest.LevelError,
			"stage": "b/step",
		}},
			logtest.Picked(logs.All(t, rolestack.EventStartFailed), "level", "stage"))
	})
}

func TestRollbackGetsTheFullBudgetAfterASignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lower := &rolestacktest.Layer{
			Name:   "a",
			Budget: rollbackBudget,
		}
		waiting := &rolestacktest.Layer{
			Name:         "b",
			Starting:     rolestacktest.StartReturnsTheCause,
			StopWaitsCtx: true,
		}
		role := rolestacktest.Stack(&logtest.EventLog{}, lower, waiting)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		for _, current := range []*rolestacktest.Layer{waiting, lower} {
			entry := current.Entered()
			if entry.Err != nil {
				t.Errorf("stop of %s began with %v, want nil", current.Name, entry.Err)
			}
			difftest.Assert(t, "budget left at the stop of "+current.Name, current.StopBudget(), entry.Remaining)
		}
		want := []map[string]any{
			{
				"layer":           "b",
				"elapsed_seconds": rolestacktest.Budget.Seconds(),
			},
			{
				"layer":           "a",
				"elapsed_seconds": float64(0),
			},
		}
		difftest.Assert(t, "layer_stopped lines", want,
			logtest.Picked(logs.All(t, rolestack.EventLayerStopped), "layer", "elapsed_seconds"))
		difftest.Assert(t, "start_canceled lines", []map[string]any{{
			"stage": "b",
		}},
			logtest.Picked(logs.All(t, rolestack.EventStartCanceled), "stage"))
	})
}

func TestATwoComponentLayerStopsCleanly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := rolestacktest.Stack(
			&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "a",
				Units: []rolestacktest.Unit{{
					Name: "a/x",
				}, {
					Name: "a/y",
				}},
			},
		)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		logtest.AssertNoLine(t, logs, rolestack.EventComponentExit)
		logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
	})
}

func TestASignalWhileAnyLayerStartsIsCodeZero(t *testing.T) {
	names := []string{"a", "b", "c"}
	tests := []struct {
		Name string
		Args int
		Want []string
	}{
		{
			Name: "a signal while the first layer starts stops only it",
			Args: 0,
			Want: []string{"start a", "stop a"},
		},
		{
			Name: "a signal while the middle layer starts stops it and the one below",
			Args: 1,
			Want: []string{"start a", "start b", "stop b", "stop a"},
		},
		{
			Name: "a signal while the last layer starts stops them all",
			Args: 2,
			Want: []string{"start a", "start b", "start c", "stop c", "stop b", "stop a"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				events, logs := &logtest.EventLog{}, &logtest.Buffer{}
				layers := make([]*rolestacktest.Layer, 0, len(names))
				for _, name := range names {
					layers = append(layers, &rolestacktest.Layer{
						Name: name,
					})
				}
				layers[tt.Args].Starting = rolestacktest.StartReturnsTheCause
				code := rolestacktest.SignalServed(t, rolestacktest.Stack(events, layers...), logs)
				rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
				difftest.Assert(t, "events", tt.Want, events.List())
				difftest.Assert(t, "timeline", []string{"starting", "draining", "stopped"}, rolestacktest.Timeline(t, logs))
				difftest.Assert(t, "start_canceled lines", []map[string]any{{
					"stage": names[tt.Args],
				}},
					logtest.Picked(logs.All(t, rolestack.EventStartCanceled), "stage"))
			})
		})
	}
}

func TestASignalBeforeTheFirstLayerStartsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		role := rolestacktest.Stack(events, &rolestacktest.Layer{
			Name: "a",
		}, &rolestacktest.Layer{
			Name: "b",
		})
		rolestacktest.AssertCode(t, <-rolestacktest.Launch(t, role, signaltest.AlreadySignalled, logs), rolestack.ExitOK, logs)
		difftest.Assert(t, "events", []string(nil), events.List())
		difftest.Assert(t, "start_canceled lines", []map[string]any{{
			"stage": rolestack.StageStarting,
		}},
			logtest.Picked(logs.All(t, rolestack.EventStartCanceled), "stage"))
		logtest.AssertNoLine(t, logs, rolestack.EventLayerStopped)
	})
}

func TestASignalAfterTheLastLayerNamesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		logger := logtest.Logger(logs)
		life := rolestack.NewLifecycle(logger)
		role := rolestacktest.With(&rolestack.Stack{}, life, logger)
		last := &rolestacktest.Layer{
			Name:     "last",
			Starting: rolestacktest.StartIgnoresTheSignal,
			OnStart:  notify.Send,
		}
		role.Layers = []rolestack.Layer{
			role.StatsLayer(),
			last.Build(&logtest.EventLog{}),
		}
		code := <-rolestacktest.Start(t, rolestacktest.With(role, life, logger), notify.Context)
		rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
		difftest.Assert(t, "start_canceled lines", []map[string]any{{
			"stage": "last",
		}},
			logtest.Picked(logs.All(t, rolestack.EventStartCanceled), "stage"))
		difftest.Assert(t, "timeline", []string{"starting", "draining", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "final reports", []map[string]any(nil), rolestack.FinalReports(t, logs))
	})
}

func TestALayerThatIgnoresTheSignalEndsTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		role := rolestacktest.Stack(events,
			&rolestacktest.Layer{
				Name: "a",
			},
			&rolestacktest.Layer{
				Name:     "b",
				Starting: rolestacktest.StartIgnoresTheSignal,
			},
			&rolestacktest.Layer{
				Name: "c",
			},
		)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		difftest.Assert(t, "events", []string{"start a", "start b", "stop b", "stop a"}, events.List())
		difftest.Assert(t, "start_canceled lines", []map[string]any{{
			"stage": "b",
		}},
			logtest.Picked(logs.All(t, rolestack.EventStartCanceled), "stage"))
	})
}

func failingOnRelease() *rolestacktest.Layer {
	return &rolestacktest.Layer{
		Name: "a",
		Units: []rolestacktest.Unit{
			{
				Name: "a/run",
				Err:  rolestack.ErrA,
				Exit: rolestacktest.ExitOnRelease,
			},
		},
	}
}

func TestAUnitFailureAbortsTheWaitingStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		lower := failingOnRelease()
		role := rolestacktest.Stack(events,
			lower,
			&rolestacktest.Layer{
				Name:     "b",
				Starting: rolestacktest.StartReturnsTheCause,
				OnStart:  lower.Free,
			},
		)
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		synctest.Wait()
		difftest.Assert(t, "timeline", []string{"starting", "aborting", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "error lines", []map[string]any{{
			"msg":       rolestack.EventComponentExit,
			"component": "a/run",
		}},
			logtest.Picked(logtest.ErrorLines(t, logs), "msg", "component"))
		logtest.AssertNoLine(t, logs, rolestack.EventStartFailed)
		logtest.AssertNoLine(t, logs, rolestack.EventSignal)
		difftest.Assert(t, "events", []string{"start a", "start b", "stop b", "stop a"}, events.List())
	})
}

func TestAUnitExitKeepsAnIndependentStartFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lower := failingOnRelease()
		role := rolestacktest.Stack(&logtest.EventLog{},
			lower,
			&rolestacktest.Layer{
				Name:       "b",
				OnStart:    lower.Free,
				StartDelay: time.Second,
				StartErr: &rolestack.StageError{
					Stage: "b/step",
					Err:   rolestack.ErrB,
				},
			},
		)
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		logtest.AssertErrors(t, logs, rolestack.EventComponentExit)
		want := []map[string]any{
			{
				"level":    logtest.LevelWarn,
				"stage":    "b/step",
				"followup": true,
				"error":    rolestack.ErrB.Error(),
			},
		}
		difftest.Assert(t, "start_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventStartFailed), "level", "stage", "followup", "error"))
	})
}

func TestASignalAfterAUnitFailureKeepsCodeOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		lower := failingOnRelease()
		role := rolestacktest.Stack(&logtest.EventLog{},
			lower,
			&rolestacktest.Layer{
				Name: "b",
				OnStart: func() {
					lower.Free()
					notify.Send()
				},
				StartDelay: time.Second,
			},
		)
		rolestacktest.AssertCode(t, <-rolestacktest.Launch(t, role, notify.Context, logs), rolestack.ExitFailure, logs)
		synctest.Wait()
		difftest.Assert(t, "timeline", []string{"starting", "aborting", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "signal lines", []map[string]any{{
			"level": logtest.LevelInfo,
			"state": string(rolestack.StateAborting),
		}},
			logtest.Picked(logs.All(t, rolestack.EventSignal), "level", "state"))
	})
}

func TestASignalPendingAtTheAbortIsLoggedAfterTheAbortingState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		lower := failingOnRelease()
		role := rolestacktest.Stack(&logtest.EventLog{},
			lower,
			&rolestacktest.Layer{
				Name: "b",
				OnStart: func() {
					lower.Free()
					notify.Send()
				},
				StartDelay: time.Second,
			},
		)
		logger := slowLineLogger(logs, rolestack.EventState)
		life := rolestack.NewLifecycle(logger)
		code := <-rolestacktest.Start(t, rolestacktest.With(role, life, logger), notify.Context)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"msg":   rolestack.EventState,
				"state": string(rolestack.StateAborting),
			},
			{
				"msg":   rolestack.EventSignal,
				"state": string(rolestack.StateAborting),
			},
		}
		difftest.Assert(t, "aborting and signal lines", want, abortingLines(t, logs))
	})
}

func abortingLines(t *testing.T, logs *logtest.Buffer) []map[string]any {
	t.Helper()
	return lo.Filter(
		logtest.Picked(logs.Records(t), "msg", "state"),
		func(line map[string]any, _ int) bool {
			return line["state"] == string(rolestack.StateAborting)
		},
	)
}

func TestASignalWhileAbortingIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		held := make(chan struct{})
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "a",
				Units: []rolestacktest.Unit{
					{
						Name: "a/run",
						Err:  rolestack.ErrA,
						Exit: rolestacktest.ExitAtOnce,
					},
				},
				StopHold: held,
			},
			&rolestacktest.Layer{
				Name:     "b",
				Starting: rolestacktest.StartReturnsTheCause,
			},
		)
		done := rolestacktest.Launch(t, role, notify.Context, logs)
		synctest.Wait()
		notify.Send()
		synctest.Wait()
		if notify.Stops.Load() == 0 {
			t.Error("a signal while aborting left the signals registered")
		}
		difftest.Assert(t, "signal lines", []map[string]any{{
			"level": logtest.LevelInfo,
			"state": string(rolestack.StateAborting),
		}},
			logtest.Picked(logs.All(t, rolestack.EventSignal), "level", "state"))
		close(held)
		rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	})
}

type slowLineHandler struct {
	slog.Handler
	message string
}

func (h slowLineHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == h.message {
		time.Sleep(signalLogDelay)
	}
	return h.Handler.Handle(ctx, record)
}

func slowLineLogger(logs *logtest.Buffer, message string) *slog.Logger {
	return slog.New(slowLineHandler{
		Handler: logtest.Logger(logs).Handler(),
		message: message,
	})
}

func TestASignalWhileAbortingIsLoggedBeforeStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		held := make(chan struct{})
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "a",
				Units: []rolestacktest.Unit{
					{
						Name: "a/run",
						Err:  rolestack.ErrA,
						Exit: rolestacktest.ExitAtOnce,
					},
				},
				StopHold: held,
			},
		)
		logger := slowLineLogger(logs, rolestack.EventSignal)
		life := rolestack.NewLifecycle(logger)
		done := rolestacktest.Start(t, rolestacktest.With(role, life, logger), notify.Context)
		synctest.Wait()
		notify.Send()
		synctest.Wait()
		close(held)
		rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
		time.Sleep(signalLogDelay)
		synctest.Wait()
		records := logs.Records(t)
		last := logtest.Picked(records[len(records)-1:], "msg", "state")
		difftest.Assert(
			t,
			"last line",
			[]map[string]any{{
				"msg":   rolestack.EventState,
				"state": string(rolestack.StateStopped),
			}},
			last,
		)
		difftest.Assert(t, "signal lines", 1, len(logs.All(t, rolestack.EventSignal)))
	})
}

func TestAFailureOnTheLastStartStepIsNotServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		logger := logtest.Logger(logs)
		life := rolestack.NewLifecycle(logger)
		role := rolestacktest.With(&rolestack.Stack{}, life, logger)
		last := &rolestacktest.Layer{
			Name: "c",
			Units: []rolestacktest.Unit{
				{
					Name: "c/run",
					Err:  rolestack.ErrC,
					Exit: rolestacktest.ExitAtOnce,
				},
			},
			StartDelay: time.Millisecond,
		}
		role.Layers = []rolestack.Layer{
			role.StatsLayer(),
			last.Build(&logtest.EventLog{}),
		}
		code := <-rolestacktest.Start(t, rolestacktest.With(role, life, logger), signaltest.NewNotify().Context)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		if life.Served() {
			t.Error("a stack whose last unit failed during the start was served")
		}
		difftest.Assert(t, "timeline", []string{"starting", "aborting", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "final reports", []map[string]any(nil), rolestack.FinalReports(t, logs))
	})
}

func freeAndSettle(current *rolestacktest.Layer) func() {
	return func() {
		current.Free()
		time.Sleep(rolestacktest.SettleTime)
	}
}

func TestALateUnitFailureIsCountedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lower := &rolestacktest.Layer{
			Name: "a",
			Units: []rolestacktest.Unit{
				{
					Name: "a/run",
					Err:  rolestack.ErrA,
					Exit: rolestacktest.ExitOnRelease,
				},
			},
		}
		upper := &rolestacktest.Layer{
			Name:   "c",
			OnStop: freeAndSettle(lower),
		}
		code := rolestacktest.SignalServed(t, rolestacktest.Stack(&logtest.EventLog{}, lower, upper), logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		difftest.Assert(t, "timeline", []string{"starting", "serving", "draining", "stopped"}, rolestacktest.Timeline(t, logs))
		difftest.Assert(t, "signal lines", []map[string]any{{
			"level": logtest.LevelInfo,
		}},
			logtest.Picked(logs.All(t, rolestack.EventSignal), "level", "state"))
		logtest.AssertErrors(t, logs, rolestack.EventComponentExit)
		logtest.AssertNoLine(t, logs, rolestack.EventStopFailed)
	})
}

func TestALateExitAfterAFailedStartIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lower := &rolestacktest.Layer{
			Name: "x",
			Units: []rolestacktest.Unit{
				{
					Name: "x/run",
					Err:  rolestack.ErrX,
					Exit: rolestacktest.ExitOnRelease,
				},
			},
		}
		failing := &rolestacktest.Layer{
			Name: "c",
			StartErr: &rolestack.StageError{
				Stage: "c/step",
				Err:   rolestack.ErrC,
			},
			OnStop: freeAndSettle(lower),
		}
		stack := rolestacktest.Stack(&logtest.EventLog{}, lower, failing)
		code := <-rolestacktest.Launch(t, stack, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		logtest.AssertErrors(t, logs, rolestack.EventStartFailed)
		difftest.Assert(t, "component_exit lines", []map[string]any{{
			"level":    logtest.LevelWarn,
			"followup": true,
		}},
			logtest.Picked(logs.All(t, rolestack.EventComponentExit), "level", "followup"))
	})
}

type stopFailureWant struct {
	Stops  []string
	Failed []map[string]any
}

func TestAStopFailureIsCodeOne(t *testing.T) {
	tests := []struct {
		Name string
		Args map[string]error
		Want stopFailureWant
	}{
		{
			Name: "the top layer fails its stop",
			Args: map[string]error{
				"c": rolestack.ErrC,
			},
			Want: stopFailureWant{
				Stops: []string{"layer_stop_failed c", "layer_stopped b", "layer_stopped a"},
				Failed: []map[string]any{
					{
						"level":  logtest.LevelError,
						"layers": []any{"c"},
						"error":  "c: " + rolestack.ErrC.Error(),
					},
				},
			},
		},
		{
			Name: "the middle layer abandons a step",
			Args: map[string]error{
				"b": ctxtime.ErrStepAbandoned,
			},
			Want: stopFailureWant{
				Stops: []string{"layer_stopped c", "layer_stop_failed b", "layer_stopped a"},
				Failed: []map[string]any{
					{
						"level":  logtest.LevelError,
						"layers": []any{"b"},
						"error":  "b: " + ctxtime.ErrStepAbandoned.Error(),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				role := rolestacktest.Stack(&logtest.EventLog{},
					&rolestacktest.Layer{
						Name:    "a",
						StopErr: tt.Args["a"],
					},
					&rolestacktest.Layer{
						Name:    "b",
						StopErr: tt.Args["b"],
					},
					&rolestacktest.Layer{
						Name:    "c",
						StopErr: tt.Args["c"],
					},
				)
				rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitFailure, logs)
				difftest.Assert(t, "stop lines", tt.Want.Stops, rolestacktest.StopLines(t, logs))
				difftest.Assert(t, "stop_failed lines", tt.Want.Failed,
					logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "layers", "error"))
			})
		})
	}
}

func TestAStuckLayerStopIsAbandonedAndNamed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		held := make(chan struct{})
		lower := &rolestacktest.Layer{
			Name: "a",
		}
		role := rolestacktest.Stack(
			&logtest.EventLog{},
			lower,
			&rolestacktest.Layer{
				Name:     "b",
				StopHold: held,
			},
		)
		done := rolestacktest.Launch(t, role, notify.Context, logs)
		synctest.Wait()
		began := time.Now()
		notify.Send()
		code := <-done
		close(held)
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		difftest.Assert(t, "next layer stop after the signal", role.Layers[1].StopWithin(), lower.Entered().At.Sub(began))
		want := []map[string]any{
			{
				"layer":           "b",
				"elapsed_seconds": role.Layers[1].StopWithin().Seconds(),
				"error":           rolestack.ErrStopAbandoned.Error(),
			},
		}
		difftest.Assert(t, "layer_stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventLayerStopFailed), "layer", "elapsed_seconds", "error"))
		difftest.Assert(t, "stop_failed lines", []map[string]any{{
			"level":  logtest.LevelError,
			"layers": []any{"b"},
		}},
			logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "layers"))
	})
}

func TestANameDeclaredByTwoLayersFailsTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, logs := &logtest.EventLog{}, &logtest.Buffer{}
		role := rolestacktest.Stack(events,
			&rolestacktest.Layer{
				Name:       "a",
				Components: []string{"dup"},
			},
			&rolestacktest.Layer{
				Name:       "b",
				Components: []string{"dup"},
			},
		)
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		difftest.Assert(t, "events", []string(nil), events.List())
		want := []map[string]any{
			{
				"msg":   rolestack.EventStartFailed,
				"stage": rolestack.StageStarting,
				"error": "dup: " + rolestack.ErrDuplicateComponent.Error(),
			},
		}
		difftest.Assert(t, "error lines", want, logtest.Picked(logtest.ErrorLines(t, logs), "msg", "stage", "error"))
	})
}

func TestARespawnedNameIsAnUnexpectedExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		respawning := &rolestacktest.Layer{
			Name:       "a",
			Components: []string{"a/run"},
			Units: []rolestacktest.Unit{{
				Name: "a/run",
			}, {
				Name: "a/run",
			}},
			WaitFor: []string{"a/run"},
		}
		stack := rolestacktest.Stack(&logtest.EventLog{}, respawning)
		code := <-rolestacktest.Launch(t, stack, signaltest.NewNotify().Context, logs)
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"msg":   rolestack.EventComponentExit,
				"error": "a/run: component exited unexpectedly: " + rolestack.ErrDuplicateComponent.Error(),
			},
		}
		difftest.Assert(t, "error lines", want, logtest.Picked(logtest.ErrorLines(t, logs), "msg", "error"))
		logtest.AssertNoLine(t, logs, rolestack.EventStopFailed)
		difftest.Assert(t, "a/run runs", int32(1), respawning.Runs.Load())
	})
}

func TestAnExitErrorAfterStoppingIsReportedOnce(t *testing.T) {
	tests := []struct {
		Name string
		Args []string
		Want string
	}{
		{
			Name: "the layer returns the error it waited for",
			Args: []string{"a/run"},
			Want: "a: " + rolestack.ErrA.Error(),
		},
		{
			Name: "the stack names the error the layer forgot to wait for",
			Args: nil,
			Want: "a: a/run: " + rolestack.ErrA.Error(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				failing := &rolestacktest.Layer{
					Name: "a",
					Units: []rolestacktest.Unit{
						{
							Name: "a/run",
							Err:  rolestack.ErrA,
						},
					},
					WaitFor: tt.Args,
				}
				code := rolestacktest.SignalServed(t, rolestacktest.Stack(&logtest.EventLog{}, failing), logs)
				rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
				want := []map[string]any{
					{
						"level": logtest.LevelError,
						"state": string(rolestack.StateDraining),
						"error": tt.Want,
					},
				}
				difftest.Assert(t, "stop_failed lines", want,
					logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "state", "error", "followup"))
				difftest.Assert(t, "stop lines", []string{"layer_stop_failed a"}, rolestacktest.StopLines(t, logs))
				logtest.AssertNoLine(t, logs, rolestack.EventComponentExit)
			})
		})
	}
}

func TestAForgottenWaitDuringARollbackIsAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "x",
				Units: []rolestacktest.Unit{
					{
						Name: "x/run",
						Err:  rolestack.ErrX,
					},
				},
			},
			&rolestacktest.Layer{
				Name: "c",
				StartErr: &rolestack.StageError{
					Stage: "c/step",
					Err:   rolestack.ErrC,
				},
			},
		)
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"level":    logtest.LevelWarn,
				"followup": true,
				"state":    string(rolestack.StateAborting),
				"error":    "x: x/run: " + rolestack.ErrX.Error(),
			},
		}
		difftest.Assert(t, "stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "followup", "state", "error"))
		logtest.AssertErrors(t, logs, rolestack.EventStartFailed)
	})
}

func TestAUnitExitAndAStopFailureLogOneError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "x",
				Units: []rolestacktest.Unit{
					{
						Name: "x/run",
						Err:  rolestack.ErrX,
					},
				},
			},
			&rolestacktest.Layer{
				Name: "a",
				Units: []rolestacktest.Unit{
					{
						Name: "a/run",
						Err:  rolestack.ErrA,
						Exit: rolestacktest.ExitAtOnce,
					},
				},
			},
		)
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"level":    logtest.LevelWarn,
				"followup": true,
				"state":    string(rolestack.StateAborting),
			},
		}
		difftest.Assert(t, "stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "followup", "state"))
		logtest.AssertErrors(t, logs, rolestack.EventComponentExit)
	})
}

func TestTwoFailedLayersOnACleanSignalLogOneError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := rolestacktest.Stack(
			&logtest.EventLog{},
			&rolestacktest.Layer{
				Name:    "a",
				StopErr: rolestack.ErrA,
			},
			&rolestacktest.Layer{
				Name:    "b",
				StopErr: rolestack.ErrB,
			},
		)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"level":  logtest.LevelError,
				"layers": []any{"b", "a"},
				"error":  "b: " + rolestack.ErrB.Error() + "\na: " + rolestack.ErrA.Error(),
			},
		}
		difftest.Assert(t, "stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "layers", "error", "followup"))
		logtest.AssertErrors(t, logs, rolestack.EventStopFailed)
	})
}

func TestAnIncidentDuringTheStopMakesTheStopFailureAFollowup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lower := &rolestacktest.Layer{
			Name: "a",
			Units: []rolestacktest.Unit{
				{
					Name: "a/run",
					Err:  rolestack.ErrA,
					Exit: rolestacktest.ExitOnRelease,
				},
			},
		}
		upper := &rolestacktest.Layer{
			Name:    "c",
			OnStop:  freeAndSettle(lower),
			StopErr: rolestack.ErrC,
		}
		code := rolestacktest.SignalServed(t, rolestacktest.Stack(&logtest.EventLog{}, lower, upper), logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"level":    logtest.LevelWarn,
				"followup": true,
				"state":    string(rolestack.StateDraining),
				"error":    "c: " + rolestack.ErrC.Error(),
			},
		}
		difftest.Assert(t, "stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "followup", "state", "error"))
		logtest.AssertErrors(t, logs, rolestack.EventComponentExit)
	})
}

func pauseFor(pause time.Duration) func() {
	return func() {
		time.Sleep(pause)
	}
}

func TestAnExitAfterAnAbandonedStepNamesItsOwnError(t *testing.T) {
	lateExit := rolestacktest.Unit{
		Name:  "a/run",
		Err:   rolestack.ErrA,
		Delay: lateUnitExit,
	}
	tests := []struct {
		Name string
		Args *rolestacktest.Layer
	}{
		{
			Name: "a step that gives up without waiting",
			Args: &rolestacktest.Layer{
				Name:    "a",
				Units:   []rolestacktest.Unit{lateExit},
				OnStop:  pauseFor(abandonedStep),
				StopErr: ctxtime.ErrStepAbandoned,
			},
		},
		{
			Name: "a step that waits on a shorter deadline",
			Args: &rolestacktest.Layer{
				Name:       "a",
				Units:      []rolestacktest.Unit{lateExit},
				WaitFor:    []string{"a/run"},
				WaitBudget: abandonedStep,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				code := rolestacktest.SignalServed(t, rolestacktest.Stack(&logtest.EventLog{}, tt.Args), logs)
				rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
				want := []map[string]any{
					{
						"layer":           "a",
						"elapsed_seconds": lateUnitExit.Seconds(),
						"error":           ctxtime.ErrStepAbandoned.Error() + "\na/run: " + rolestack.ErrA.Error(),
					},
				}
				difftest.Assert(t, "layer_stop_failed lines", want,
					logtest.Picked(logs.All(t, rolestack.EventLayerStopFailed), "layer", "elapsed_seconds", "error"))
			})
		})
	}
}

func TestAComponentOutlivingItsStopIsAStopFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		stuck := &rolestacktest.Layer{
			Name: "a",
			Units: []rolestacktest.Unit{
				{
					Name: "a/run",
					Exit: rolestacktest.ExitOnRelease,
				},
			},
		}
		code := rolestacktest.SignalServed(t, rolestacktest.Stack(&logtest.EventLog{}, stuck), logs)
		stuck.Free()
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"layer":           "a",
				"elapsed_seconds": rolestack.ExitGrace.Seconds(),
				"error":           "a/run: " + rolestack.ErrComponentOutlivedStop.Error(),
			},
		}
		difftest.Assert(t, "layer_stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventLayerStopFailed), "layer", "elapsed_seconds", "error"))
	})
}

func undeclaredExit(t *testing.T, role *rolestack.Stack) []map[string]any {
	t.Helper()
	logs := &logtest.Buffer{}
	code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
	rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventStopFailed)
	return logtest.Picked(logs.All(t, rolestack.EventComponentExit), "level", "error")
}

func TestAnUndeclaredSpawnFailsTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spawning := &rolestacktest.Layer{
			Name:       "a",
			Components: []string{},
			Units: []rolestacktest.Unit{{
				Name: "z/run",
			}},
		}
		got := undeclaredExit(t, rolestacktest.Stack(&logtest.EventLog{}, spawning))
		want := []map[string]any{
			{
				"level": logtest.LevelError,
				"error": "z/run: component exited unexpectedly: layer a: " + rolestack.ErrUndeclaredComponent.Error(),
			},
		}
		difftest.Assert(t, "component_exit lines", want, got)
		difftest.Assert(t, "undeclared runs", int32(0), spawning.Runs.Load())
	})
}

func TestAnUndeclaredSpawnNamesItsStackLayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spawning := &rolestacktest.Layer{
			Name:       "a",
			Components: []string{"a/run"},
			Units: []rolestacktest.Unit{{
				Name: "z/run",
			}},
		}
		got := undeclaredExit(t, rolestacktest.Stack(&logtest.EventLog{}, spawning))
		want := []map[string]any{
			{
				"level": logtest.LevelError,
				"error": "z/run: component exited unexpectedly: layer a: " + rolestack.ErrUndeclaredComponent.Error(),
			},
		}
		difftest.Assert(t, "component_exit lines", want, got)
	})
}

func TestAnUndeclaredSpawnOfATakenNameIsUndeclared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "a",
				Units: []rolestacktest.Unit{{
					Name: "a/run",
				}},
				WaitFor: []string{"a/run"},
			},
			&rolestacktest.Layer{
				Name:       "b",
				Components: []string{},
				Units: []rolestacktest.Unit{{
					Name: "a/run",
				}},
			},
		)
		want := []map[string]any{
			{
				"level": logtest.LevelError,
				"error": "a/run: component exited unexpectedly: layer b: " + rolestack.ErrUndeclaredComponent.Error(),
			},
		}
		difftest.Assert(t, "component_exit lines", want, undeclaredExit(t, role))
	})
}

func TestWaitingForAnUndeclaredNameIsAStopFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := rolestacktest.Stack(
			&logtest.EventLog{},
			&rolestacktest.Layer{
				Name:    "a",
				WaitFor: []string{"misspelled"},
			},
		)
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"level": logtest.LevelError,
				"error": "a: wait misspelled: " + rolestack.ErrUndeclaredComponent.Error(),
			},
		}
		difftest.Assert(t, "stop_failed lines", want, logtest.Picked(logs.All(t, rolestack.EventStopFailed), "level", "error"))
	})
}

type drainingProbe struct {
	logs        *logtest.Buffer
	notify      *signaltest.Notify
	atDraining  atomic.Int32
	sawDraining atomic.Bool
}

func (p *drainingProbe) Write(line []byte) (int, error) {
	if strings.Contains(string(line), `"state":"draining"`) {
		p.atDraining.Store(p.notify.Stops.Load())
		p.sawDraining.Store(true)
	}
	return p.logs.Write(line)
}

func TestTheSignalIsUnregisteredBeforeTheStackStops(t *testing.T) {
	for run := range signalOrderRuns {
		notify := signaltest.NewNotify()
		probe := &drainingProbe{
			logs:   &logtest.Buffer{},
			notify: notify,
		}
		var atStop atomic.Int32
		first := &rolestacktest.Layer{
			Name: "a",
			OnStop: func() {
				atStop.Store(notify.Stops.Load())
			},
		}
		logger := slog.New(slog.NewJSONHandler(probe, nil))
		life := rolestack.NewLifecycle(logger)
		stack := rolestacktest.With(rolestacktest.Stack(&logtest.EventLog{}, first), life, logger)
		done := rolestacktest.Start(t, stack, notify.Context)
		waittest.EventuallyEvery(t, "ready", waittest.Within, signalOrderPause, life.Ready)
		notify.Send()
		<-done
		if atStop.Load() == 0 || !probe.sawDraining.Load() || probe.atDraining.Load() == 0 {
			t.Fatalf("run %d: the stack stopped with the signals still registered (stop: %d, draining: %d)",
				run, atStop.Load(), probe.atDraining.Load())
		}
	}
}

type valueLayer struct {
	value atomic.Int64
}

func (v *valueLayer) Start(context.Context, rolestack.Supervisor) error {
	v.value.Store(1)
	return nil
}

func (v *valueLayer) Stop(context.Context) error {
	v.value.Store(2)
	return nil
}

func TestTheFinalReportCarriesAStoppedLayersValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		logger := logtest.Logger(logs)
		life := rolestack.NewLifecycle(logger)
		role := rolestacktest.With(&rolestack.Stack{}, life, logger)
		upper := &valueLayer{}
		role.Layers = []rolestack.Layer{
			role.StatsLayer(),
			{
				Name: "upper",
				Unit: upper,
				StatsGroups: func(context.Context) []slog.Attr {
					return []slog.Attr{slog.Int64("upper", upper.value.Load())}
				},
				Sample: func(context.Context, *selfalert.Sample) {
					upper.value.Load()
				},
				StopBudget: rolestacktest.Budget,
			},
		}
		done := rolestacktest.Start(t, rolestacktest.With(role, life, logger), notify.Context)
		time.Sleep(2 * rolestack.StatsInterval)
		notify.Send()
		rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
		finals := logtest.Picked(rolestack.FinalReports(t, logs), "upper")
		difftest.Assert(t, "final report", []map[string]any{{
			"upper": float64(2),
		}}, finals)
	})
}

func correlatedRollback() *rolestack.Stack {
	exiting := &rolestacktest.Layer{
		Name: "x",
		Units: []rolestacktest.Unit{
			{
				Name: "x/run",
				Err:  rolestack.ErrX,
				Exit: rolestacktest.ExitOnRelease,
			},
		},
	}
	failing := &rolestacktest.Layer{
		Name: "c",
		StartErr: &rolestack.StageError{
			Stage: "c/step",
			Err:   rolestack.ErrC,
		},
		OnStart: exiting.Free,
	}
	return rolestacktest.Stack(&logtest.EventLog{}, exiting, failing)
}

func TestACorrelatedRollbackLogsOneError(t *testing.T) {
	for _, procs := range []int{runtime.GOMAXPROCS(0), 1} {
		t.Run(fmt.Sprintf("GOMAXPROCS=%d", procs), func(t *testing.T) {
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
			for run := range rolestack.StressRuns {
				logs := &logtest.Buffer{}
				code := rolestack.Launch(t.Context(), signaltest.NewNotify().Context, rolestacktest.With(
					correlatedRollback(),
					rolestack.NewLifecycle(logtest.Logger(logs)),
					logtest.Logger(logs),
				))
				if diff := cmp.Diff(rolestack.ExitFailure, code); diff != "" {
					t.Fatalf("run %d: code mismatch (-want +got):\n%s", run, diff)
				}
				if found := logtest.ErrorLines(t, logs); len(found) != 1 {
					t.Fatalf("run %d: error lines = %v, want one", run, logtest.Messages(found))
				}
			}
		})
	}
}

func TestNoLineIsWrittenAfterLaunchStackReturns(t *testing.T) {
	for run := range rolestack.StressRuns {
		logs := &logtest.Buffer{}
		rolestack.Launch(
			t.Context(),
			signaltest.NewNotify().Context,
			rolestacktest.With(correlatedRollback(), rolestack.NewLifecycle(logtest.Logger(logs)), logtest.Logger(logs)),
		)
		returned := len(logs.Records(t))
		time.Sleep(rolestack.LateLineInterval)
		if diff := cmp.Diff(returned, len(logs.Records(t))); diff != "" {
			t.Fatalf("run %d: lines at return and a moment later (-want +got):\n%s\n%s", run, diff, logs.String())
		}
	}
}

func TestAStuckStatsLayerOutlivesItsStop(t *testing.T) {
	outlivedStats := rolestack.ComponentStats + ": " + rolestack.ErrComponentOutlivedStop.Error()
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		logger := logtest.Logger(logs)
		life := rolestack.NewLifecycle(logger)
		release := make(chan struct{})
		role := rolestacktest.With(&rolestack.Stack{}, life, logger)
		hanging := (&rolestacktest.Layer{
			Name: "hanging",
		}).Build(&logtest.EventLog{})
		hanging.StatsGroups = func(context.Context) []slog.Attr {
			<-release
			return nil
		}
		role.Layers = []rolestack.Layer{role.StatsLayer(), hanging}
		done := rolestacktest.Start(t, rolestacktest.With(role, life, logger), notify.Context)
		time.Sleep(rolestack.StatsInterval + rolestack.TickSlack)
		synctest.Wait()
		notify.Send()
		code := <-done
		close(release)
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		want := []map[string]any{
			{
				"layer":           rolestack.LayerStats,
				"elapsed_seconds": (rolestack.ExitGrace + rolestack.FinalReportBudget).Seconds(),
				"error":           ctxtime.ErrStepAbandoned.Error() + "\n" + outlivedStats,
			},
		}
		difftest.Assert(t, "layer_stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventLayerStopFailed), "layer", "elapsed_seconds", "error"))
	})
}

type budgetProbe struct {
	release    chan struct{}
	stopBudget time.Duration
}

func (p *budgetProbe) Start(_ context.Context, sup rolestack.Supervisor) error {
	sup.Spawn("p/run", func() error {
		<-p.release
		return nil
	})
	return nil
}

func (p *budgetProbe) Stop(ctx context.Context) error {
	deadline, _ := ctx.Deadline()
	p.stopBudget = time.Until(deadline)
	<-ctx.Done()
	return nil
}

func TestAStopGetsItsBudgetAndTheComponentsAFreshGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		probe := &budgetProbe{
			release: make(chan struct{}),
		}
		role := &rolestack.Stack{
			Layers: []rolestack.Layer{
				{
					Name:       "p",
					Unit:       probe,
					Components: []string{"p/run"},
					StopBudget: rolestacktest.Budget,
				},
			},
		}
		code := rolestacktest.SignalServed(t, role, logs)
		close(probe.release)
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		difftest.Assert(t, "unit stop budget", rolestacktest.Budget, probe.stopBudget)
		want := []map[string]any{
			{
				"layer":           "p",
				"elapsed_seconds": (rolestacktest.Budget + rolestack.ExitGrace).Seconds(),
				"error":           "p/run: " + rolestack.ErrComponentOutlivedStop.Error(),
			},
		}
		difftest.Assert(t, "layer_stop_failed lines", want,
			logtest.Picked(logs.All(t, rolestack.EventLayerStopFailed), "layer", "elapsed_seconds", "error"))
	})
}

func TestTheWatchdogAllowsTheBudgetAndTwoGraces(t *testing.T) {
	current := rolestack.Layer{
		StopBudget: time.Second,
	}
	difftest.Assert(t, "stop within", 1200*time.Millisecond, current.StopWithin())
}

func TestAwaitTurnsAnUnfinishedWaitIntoAnAbandonedStep(t *testing.T) {
	errComponent := errors.New("component failed")
	tests := []struct {
		name    string
		args    *rolestacktest.Supervised
		wantErr error
	}{
		{
			name:    "still running",
			args:    rolestacktest.Returns(false, errComponent),
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name:    "exited with an error",
			args:    rolestacktest.Returns(true, errComponent),
			wantErr: errComponent,
		},
		{
			name:    "exited clean",
			args:    rolestacktest.Returns(true, nil),
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := rolestack.Await(t.Context(), tt.args, "component")
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, ctxtime.ErrStepAbandoned) && errors.Is(err, errComponent) {
				t.Fatalf("err = %v carries both the abandonment and the component error", err)
			}
		})
	}
}

func TestWorstStopSumsEveryLayerStopWithItsExitGrace(t *testing.T) {
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{
			{
				Name:       "first",
				StopBudget: time.Second,
			},
			{
				Name:       "second",
				StopBudget: 2 * time.Second,
			},
		},
	}
	difftest.Assert(t, "worst stop", 3*time.Second+4*rolestack.ExitGrace, role.WorstStop())
}

func TestTheStatsLayerKeepsASignalDuringItsStart(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	notify.Send()
	logger := logtest.Logger(logs)
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{rolestacktest.With(&rolestack.Stack{}, rolestack.NewLifecycle(logger), logger).StatsLayer()},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}
