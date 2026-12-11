package rolestack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const leaseStress = 20000

func TestTwoExitsBeforeTheSnapshotLogOneErrorAndOneLeaseLine(t *testing.T) {
	forEachScheduler(t, func(t *testing.T) {
		firsts := map[string]int{}
		for run := range leaseStress {
			firsts[twoExitsRun(t, run)]++
		}
		t.Logf("first exits %v", firsts)
		if runtime.GOMAXPROCS(0) > 1 && (firsts["a/run"] == 0 || firsts["p0/lease"] == 0) {
			t.Errorf("first exits %v, want both orders met", firsts)
		}
	})
}

func twoExitsRun(t *testing.T, run int) string {
	logs := &logtest.Buffer{}
	ctx, fail := context.WithCancelCause(t.Context())
	sup := newSupervisor(fail, logtest.Logger(logs))
	gate := make(chan struct{})
	sup.spawn("a/run", func() error { <-gate; return ErrA })
	sup.spawn("p0/lease", func() error { <-gate; return ErrLeaseGone })
	close(gate)
	<-ctx.Done()
	<-sup.units["a/run"].done
	<-sup.units["p0/lease"].done
	outcome := sup.snapshot(func(unit error) Outcome {
		return Classify(nil, &Observed{
			Stage: "a",
			Cause: context.Cause(ctx),
			Unit:  unit,
		})
	})
	logger := logtest.Logger(logs)
	Report(ctx, logger, &outcome)
	late := lateOutcome(&outcome, sup.late(), leaseLossIn(sup.lostLease(), "a", nil), sup.claimLeaseIncident)
	Report(ctx, logger, &late)
	errs := logtest.ErrorLines(t, logs)
	lines := logs.All(t, EventLeaseLost)
	if len(errs) != 1 || len(lines) != 1 || lines[0]["partition"] != "p0" || lines[0]["stage"] != "a" ||
		sup.incident != incidentWritten {
		t.Fatalf("run %d: errors %d, lease.lost %v, mark %d\n%s", run, len(errs), lines, sup.incident, logs.String())
	}
	first, _ := errors.AsType[*UnitExitError](sup.first)
	return first.Component
}

func TestALateLossAfterRuleOneWritesNothing(t *testing.T) {
	first := Classify(nil, &Observed{
		Err:   ErrStakeLease,
		Stage: "p0",
	})
	lateExit := &UnitExitError{
		Component: "p0/lease",
		Err:       ErrLeaseGone,
	}
	late := lateOutcome(&first, lateExit, leaseLossIn(keptLeaseExit{
		err: lateExit,
	}, "p0", nil), func() bool {
		t.Fatal("owes asked after rule 1")
		return false
	})
	if diff := cmp.Diff(projected{
		code: ExitFailure,
	}, project(late), cmp.AllowUnexported(projected{})); diff != "" {
		t.Errorf("late (-want +got):\n%s", diff)
	}
}

type projected struct {
	code   ExitCode
	state  State
	reason string
	level  slog.Level
	event  string
	attrs  string
}

func project(outcome Outcome) projected {
	parts := make([]string, 0, len(outcome.Attrs))
	for _, attr := range outcome.Attrs {
		parts = append(parts, attr.Key+"="+attr.Value.String())
	}
	return projected{
		code:   outcome.Code,
		state:  outcome.State,
		reason: outcome.Reason,
		level:  outcome.Level,
		event:  outcome.Event,
		attrs:  strings.Join(parts, " "),
	}
}

func TestOutcomeOfLeaseRows(t *testing.T) {
	leaseExit := &UnitExitError{
		Component: "p0/lease",
		Err:       ErrLeaseGone,
	}
	unitExit := &UnitExitError{
		Component: "a/run",
		Err:       ErrA,
	}
	awaitLease := &StageError{
		Stage: "journal/await_streams",
		Err:   fmt.Errorf("await streams: %w", leaseExit),
	}
	resumeLease := errors.Join(&StageError{
		Stage: "p0/resume",
		Err:   ErrStakeLease.Err,
	}, unitExit)
	independentStep := &StageError{
		Stage: "a/step",
		Err:   ErrB,
	}
	canceledStep := fmt.Errorf("a step: %w", context.Canceled)
	tests := []struct {
		name string
		seen Observed
		want projected
	}{
		{"a lease exit is rule 1", Observed{
			Stage: "serving",
			Cause: leaseExit,
			Unit:  leaseExit,
		},
			projected{ExitFailure, StateAborting, reasonLeaseLost, slog.LevelError, EventLeaseLost,
				"stage=serving partition=p0 error=" + leaseExit.Error()}},
		{"a lease step error is rule 1", Observed{
			Stage: "p0",
			Err:   ErrStakeLease,
		},
			projected{ExitFailure, StateAborting, reasonLeaseLost, slog.LevelError, EventLeaseLost,
				"stage=p0/stake partition=p0 error=" + ErrStakeLease.Error()}},
		{"a lease step error after a unit exit is a followup",
			Observed{
				Stage: "a",
				Err:   ErrStakeLease,
				Cause: unitExit,
				Unit:  unitExit,
			},
			projected{ExitFailure, StateAborting, ReasonComponentExit, slog.LevelWarn, EventLeaseLost,
				"stage=p0/stake partition=p0 error=" + ErrStakeLease.Error() + " followup=true"}},
		{"a lease step error joined with the unit exit is a followup",
			Observed{
				Stage: "a",
				Err:   errors.Join(ErrStakeLease, unitExit),
				Cause: unitExit,
				Unit:  unitExit,
			},
			projected{ExitFailure, StateAborting, ReasonComponentExit, slog.LevelWarn, EventLeaseLost,
				"stage=p0/stake partition=p0 error=" + errors.Join(ErrStakeLease, unitExit).Error() + " followup=true"}},
		{"a later layer's wait carrying the lease exit names the lease's partition",
			Observed{
				Stage: "journal",
				Err:   awaitLease,
				Cause: leaseExit,
				Unit:  unitExit,
			},
			projected{ExitFailure, StateAborting, ReasonComponentExit, slog.LevelWarn, EventLeaseLost,
				"stage=journal/await_streams partition=p0 error=" + awaitLease.Error() + " followup=true"}},
		{"a resume lease loss joined with the unit exit names the partition, not the unit",
			Observed{
				Stage: "p0",
				Err:   resumeLease,
				Cause: unitExit,
				Unit:  unitExit,
			},
			projected{ExitFailure, StateAborting, ReasonComponentExit, slog.LevelWarn, EventLeaseLost,
				"stage=p0/resume partition=p0 error=" + resumeLease.Error() + " followup=true"}},
		{"a lease cause after a unit exit is rule 2", Observed{
			Stage: "a",
			Cause: leaseExit,
			Unit:  unitExit,
		},
			projected{
				code:   ExitFailure,
				state:  StateAborting,
				reason: ReasonComponentExit,
			}},
		{"an independent step failure next to a lease exit is kept on the lease line",
			Observed{
				Stage: "a",
				Err:   independentStep,
				Cause: leaseExit,
				Unit:  leaseExit,
			},
			projected{ExitFailure, StateAborting, reasonLeaseLost, slog.LevelError, EventLeaseLost,
				"stage=a/step partition=p0 error=" + leaseExit.Error() + " start_error=" + independentStep.Error()}},
		{"a canceled step next to a lease exit adds no start error",
			Observed{
				Stage: "a",
				Err:   canceledStep,
				Cause: leaseExit,
				Unit:  leaseExit,
			},
			projected{ExitFailure, StateAborting, reasonLeaseLost, slog.LevelError, EventLeaseLost,
				"stage=a partition=p0 error=" + leaseExit.Error()}},
		{"a lease step error after a lease exit is rule 1",
			Observed{
				Stage: "a",
				Err:   ErrStakeLease,
				Cause: leaseExit,
				Unit:  leaseExit,
			},
			projected{ExitFailure, StateAborting, reasonLeaseLost, slog.LevelError, EventLeaseLost,
				"stage=p0/stake partition=p0 error=" + leaseExit.Error()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, project(Classify(nil, &tt.seen)), cmp.AllowUnexported(projected{})); diff != "" {
				t.Errorf("outcome (-want +got):\n%s", diff)
			}
		})
	}
}
