package rolestack

import (
	"context"
	"errors"
	"log/slog"
)

const EventStopFailed = "lifecycle.stop_failed"

type Notify func(parent context.Context) (context.Context, context.CancelFunc)

func unwatched() {}

type stopReport struct {
	state    State
	followup bool
}

func Launch(parent context.Context, notify Notify, role *Stack) ExitCode {
	signalCtx, stopSignals := notify(parent)
	defer stopSignals()
	context.AfterFunc(signalCtx, stopSignals)
	startCtx, failStart := context.WithCancelCause(signalCtx)
	defer failStart(nil)
	sup := newSupervisor(failStart, role.Logger)
	outcome := new(startAndServe(startCtx, signalCtx, role, sup))
	if signalCtx.Err() != nil {
		stopSignals()
	}
	return stopStack(signalCtx, role, sup, outcome)
}

func stopStack(
	signalCtx context.Context,
	role *Stack,
	sup *supervisor,
	outcome *Outcome,
) ExitCode {
	settle(signalCtx, outcome, role)
	unwatch := watchAbortSignal(signalCtx, role.Logger, outcome)
	failures := role.stop(context.WithoutCancel(signalCtx), sup)
	unwatch()
	loss := leaseLossIn(sup.lostLease(), role.stageAt(role.Life.Served()), failures)
	return finishStack(signalCtx, sup, role, outcome, failures, loss)
}

func finishStack(
	signalCtx context.Context,
	sup *supervisor,
	role *Stack,
	outcome *Outcome,
	failures []StopFailure,
	loss *leaseLoss,
) ExitCode {
	late := lateOutcome(outcome, sup.late(), loss, sup.claimLeaseIncident)
	Report(signalCtx, role.Logger, &late)
	reportStopFailures(signalCtx, role.Logger, failures, stopReport{
		state:    outcome.State,
		followup: sup.incidentOpened(),
	})
	code := max(outcome.Code, late.Code, codeOf(failures))
	role.Life.Finish(code)
	return code
}

func startAndServe(
	startCtx, signalCtx context.Context,
	role *Stack,
	sup *supervisor,
) Outcome {
	role.Life.Transition(StateStarting, ReasonLaunched)
	err := role.start(startCtx, sup)
	if err == nil && startCtx.Err() == nil {
		role.Life.Serve()
		<-startCtx.Done()
	}
	stage := role.stageAt(role.Life.Served())
	rules := role.ownedRules()
	return sup.snapshot(func(unit error) Outcome {
		return Classify(rules, &Observed{
			Err:    err,
			Stage:  stage,
			Cause:  context.Cause(startCtx),
			Signal: context.Cause(signalCtx),
			Unit:   unit,
		})
	})
}

func settle(signalCtx context.Context, outcome *Outcome, role *Stack) {
	Report(signalCtx, role.Logger, outcome)
	role.Life.Transition(outcome.State, outcome.Reason)
}

func watchAbortSignal(signalCtx context.Context, logger *slog.Logger, outcome *Outcome) func() {
	if outcome.State != StateAborting {
		return unwatched
	}
	logged := make(chan struct{})
	unwatch := context.AfterFunc(signalCtx, func() {
		defer close(logged)
		logger.InfoContext(context.WithoutCancel(signalCtx), EventSignal, "state", string(StateAborting))
	})
	return func() {
		if !unwatch() {
			<-logged
		}
	}
}

func reportStopFailures(
	ctx context.Context,
	logger *slog.Logger,
	failures []StopFailure,
	report stopReport,
) {
	if len(failures) == 0 {
		return
	}
	attrs := stopFailureAttrs(failures, report.state)
	if report.followup {
		logger.WarnContext(context.WithoutCancel(ctx), EventStopFailed, append(attrs, followupKey, true)...)
		return
	}
	logger.ErrorContext(context.WithoutCancel(ctx), EventStopFailed, attrs...)
}

func stopFailureAttrs(failures []StopFailure, state State) []any {
	layers := make([]string, 0, len(failures))
	causes := make([]error, 0, len(failures))
	for _, failure := range failures {
		layers = append(layers, failure.Layer)
		causes = append(causes, failure.cause())
	}
	return []any{
		"state", string(state),
		"layers", layers,
		"error", errors.Join(causes...),
	}
}
