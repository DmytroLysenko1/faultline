package rolestack

import (
	"errors"
	"log/slog"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
)

type leaseLoss struct {
	stage     string
	partition string
	err       error
}

func leaseLost(seen *Observed) bool {
	return errors.Is(lossOf(seen), ownership.ErrLeaseLost)
}

func leaseOutcome(seen *Observed) Outcome {
	loss := lossOf(seen)
	attrs := leaseAttrs(StageOf(seen), partitionOf(loss), loss)
	if seen.Unit != nil && independentStartFailure(seen) && !carriesLeaseLoss(seen.Err) {
		attrs = append(attrs, slog.String("start_error", seen.Err.Error()))
	}
	return Outcome{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: reasonLeaseLost,
		Level:  slog.LevelError,
		Event:  EventLeaseLost,
		Attrs:  attrs,
	}
}

func lossOf(seen *Observed) error {
	if seen.Unit != nil {
		return seen.Unit
	}
	return seen.Err
}

func leaseLostAfterExit(seen *Observed) bool {
	return seen.Unit != nil && errors.Is(seen.Err, ownership.ErrLeaseLost)
}

func leaseFollowupOutcome(seen *Observed) Outcome {
	return Outcome{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: ReasonComponentExit,
		Level:  slog.LevelWarn,
		Event:  EventLeaseLost,
		Attrs:  append(leaseAttrs(StageOf(seen), partitionOf(seen.Err), seen.Err), slog.Bool("followup", true)),
	}
}

func leaseAttrs(stage, partition string, loss error) []slog.Attr {
	return []slog.Attr{
		slog.String("stage", stage),
		slog.String("partition", partition),
		slog.Any("error", loss),
	}
}

func partitionOf(loss error) string {
	return layerOf(nearestSourceOf(loss))
}

func nearestSourceOf(err error) string {
	if inner := nearestSourceIn(unwrapped(err)); inner != "" {
		return inner
	}
	return sourceOfNode(err)
}

type sourcedError interface {
	error
	source() string
}

func (e *StageError) source() string {
	return e.Stage
}

func (e *UnitExitError) source() string {
	return e.Component
}

func sourceOfNode(err error) string {
	node, found := errors.AsType[sourcedError](err)
	if !found || liesBelow(err, node) {
		return ""
	}
	return node.source()
}

func liesBelow(err, node error) bool {
	return slices.ContainsFunc(unwrapped(err), func(child error) bool {
		return errors.Is(child, node)
	})
}

func nearestSourceIn(wrapped []error) string {
	index := slices.IndexFunc(wrapped, carriesLeaseLoss)
	if index < 0 {
		return ""
	}
	return nearestSourceOf(wrapped[index])
}

type joinedErrors interface {
	Unwrap() []error
}

func unwrapped(err error) []error {
	if joined, found := err.(joinedErrors); found {
		return joined.Unwrap()
	}
	if inner := errors.Unwrap(err); inner != nil {
		return []error{inner}
	}
	return nil
}

func carriesLeaseLoss(err error) bool {
	return errors.Is(err, ownership.ErrLeaseLost)
}

func layerOf(name string) string {
	layer, _, _ := strings.Cut(name, "/")
	return layer
}

func lateOutcome(first *Outcome, late error, loss *leaseLoss, claimIncident func() bool) Outcome {
	if first.Event == EventLeaseLost || loss == nil {
		return lateExitOutcome(late)
	}
	return leaseLostOutcome(loss, claimIncident())
}

func leaseLossIn(exit keptLeaseExit, snapshotStage string, failures []StopFailure) *leaseLoss {
	if exit.err != nil {
		return &leaseLoss{
			stage:     exit.stage(snapshotStage),
			partition: partitionOf(exit.err),
			err:       exit.err,
		}
	}
	index := slices.IndexFunc(failures, lostItsLease)
	if index < 0 {
		return nil
	}
	return &leaseLoss{
		stage:     stageStopping,
		partition: failures[index].Layer,
		err:       failureCause(failures[index], index),
	}
}

func (exit keptLeaseExit) stage(snapshotStage string) string {
	if exit.beforeSnapshot {
		return snapshotStage
	}
	return stageStopping
}

func lostItsLease(failure StopFailure) bool {
	return carriesLeaseLoss(failure.Err)
}

func leaseLostOutcome(loss *leaseLoss, owed bool) Outcome {
	outcome := Outcome{
		Code:  ExitFailure,
		Level: slog.LevelError,
		Event: EventLeaseLost,
		Attrs: leaseAttrs(loss.stage, loss.partition, loss.err),
	}
	if owed {
		return outcome
	}
	outcome.Level = slog.LevelWarn
	outcome.Attrs = append(outcome.Attrs, slog.Bool("followup", true))
	return outcome
}

func lateExitOutcome(late error) Outcome {
	if late == nil {
		return Outcome{}
	}
	return Outcome{
		Code: ExitFailure,
	}
}

func codeOf(failures []StopFailure) ExitCode {
	if len(failures) == 0 {
		return ExitOK
	}
	return ExitFailure
}
