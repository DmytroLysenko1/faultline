package rolestack

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
)

const (
	EventStartFailed   = "lifecycle.start_failed"
	EventStartCanceled = "lifecycle.start_canceled"
	EventSignal        = "lifecycle.signal"
	EventLeaseLost     = "lease.lost"
	reasonLeaseLost    = "lease_lost"
	stageStopping      = "stopping"
	hintKey            = "hint"
	followupKey        = "followup"
)

type Observed struct {
	Err    error
	Stage  string
	Cause  error
	Signal error
	Unit   error
}

type Outcome struct {
	Code   ExitCode
	State  State
	Reason string
	Level  slog.Level
	Event  string
	Attrs  []slog.Attr
	Hint   string
}

type Rule struct {
	Applies func(seen *Observed) bool
	Outcome func(seen *Observed) Outcome
}

func exitRules(owned []Rule) []Rule {
	return slices.Concat([]Rule{
		{
			Applies: (*Observed).leaseLost,
			Outcome: leaseOutcome,
		},
		{
			Applies: (*Observed).startLostLease,
			Outcome: leaseFollowupOutcome,
		},
		{
			Applies: (*Observed).unitExited,
			Outcome: unitOutcome,
		},
	}, owned, []Rule{
		{
			Applies: StartFailed,
			Outcome: startFailureOutcome,
		},
		{
			Applies: (*Observed).stoppedBySignal,
			Outcome: signalOutcome,
		},
	})
}

func Classify(owned []Rule, seen *Observed) Outcome {
	if outcome, found := RuleOutcome(exitRules(owned), seen); found {
		return outcome
	}
	return unexplainedOutcome(seen)
}

func RuleOutcome(rules []Rule, seen *Observed) (Outcome, bool) {
	index := slices.IndexFunc(rules, func(rule Rule) bool {
		return rule.Applies(seen)
	})
	if index < 0 {
		return Outcome{}, false
	}
	return rules[index].Outcome(seen), true
}

func (o *Observed) unitExited() bool {
	return o.Unit != nil
}

func StartFailed(seen *Observed) bool {
	if seen.Err == nil {
		return false
	}
	return seen.Signal == nil ||
		!errors.Is(seen.Err, context.Canceled)
}

func (o *Observed) stoppedBySignal() bool {
	return o.Signal != nil &&
		errors.Is(o.Cause, o.Signal)
}

func unitOutcome(seen *Observed) Outcome {
	outcome := Outcome{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: ReasonComponentExit,
	}
	if !seen.independentStartFailure() {
		return outcome
	}
	outcome.Level = slog.LevelWarn
	outcome.Event = EventStartFailed
	outcome.Attrs = append(stageAttrs(seen, seen.Err), slog.Bool(followupKey, true))
	return outcome
}

func (o *Observed) independentStartFailure() bool {
	if o.Err == nil {
		return false
	}
	return !errors.Is(o.Err, context.Canceled) &&
		!errors.Is(o.Err, o.Cause)
}

func startFailureOutcome(seen *Observed) Outcome {
	return FailureOutcome(seen, ReasonStartFailed, seen.Err)
}

func CauseAfterStage(stage string, err error) slog.Attr {
	cause := errorAfterStage(stage, err)
	cause.Key = "cause"
	return cause
}

func hintAttrs(hint string) []slog.Attr {
	if hint == "" {
		return nil
	}
	return []slog.Attr{slog.String(hintKey, hint)}
}

func unexplainedOutcome(seen *Observed) Outcome {
	return FailureOutcome(seen, ReasonUnexplained, seen.Cause)
}

func FailureOutcome(seen *Observed, reason string, err error) Outcome {
	return Outcome{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: reason,
		Level:  slog.LevelError,
		Event:  EventStartFailed,
		Attrs:  stageAttrs(seen, err),
		Hint:   stageHint(err),
	}
}

func stageHint(err error) string {
	failure, found := errors.AsType[*StageError](err)
	if !found {
		return ""
	}
	return failure.Hint
}

func stageAttrs(seen *Observed, err error) []slog.Attr {
	stage := seen.FailedStage()
	return []slog.Attr{
		slog.String("stage", stage),
		errorAfterStage(stage, err),
	}
}

func errorAfterStage(stage string, err error) slog.Attr {
	if err == nil {
		return slog.Any("error", err)
	}
	failure, found := errors.AsType[*StageError](err)
	if !found || failure.Stage != stage {
		return slog.String("error", err.Error())
	}
	message := strings.TrimPrefix(err.Error(), stage+": ")
	return slog.String("error", message)
}

func signalOutcome(seen *Observed) Outcome {
	outcome := Outcome{
		Code:   ExitOK,
		State:  StateDraining,
		Reason: ReasonSignal,
		Level:  slog.LevelInfo,
		Event:  EventSignal,
	}
	if seen.Stage == stageServing {
		return outcome
	}
	outcome.Event = EventStartCanceled
	outcome.Attrs = []slog.Attr{slog.String("stage", seen.FailedStage())}
	return outcome
}

func (o *Observed) FailedStage() string {
	if failure, found := errors.AsType[*StageError](o.Err); found {
		return failure.Stage
	}
	return o.Stage
}

func Report(ctx context.Context, logger *slog.Logger, outcome *Outcome) {
	if outcome.Event == "" {
		return
	}
	logger.LogAttrs(
		context.WithoutCancel(ctx),
		outcome.Level, outcome.Event, slices.Concat(outcome.Attrs, hintAttrs(outcome.Hint))...,
	)
}
