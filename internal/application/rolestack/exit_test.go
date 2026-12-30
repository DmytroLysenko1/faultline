package rolestack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

type outcomeView struct {
	Code     ExitCode
	State    State
	Reason   string
	Level    slog.Level
	Event    string
	Stage    string
	Followup bool
}

func viewOf(outcome Outcome) outcomeView {
	view := outcomeView{
		Code:   outcome.Code,
		State:  outcome.State,
		Reason: outcome.Reason,
		Level:  outcome.Level,
		Event:  outcome.Event,
	}
	for _, attr := range outcome.Attrs {
		switch attr.Key {
		case "stage":
			view.Stage = attr.Value.String()
		case "followup":
			view.Followup = attr.Value.Bool()
		}
	}
	return view
}

func TestOutcomeOf(t *testing.T) {
	exit := &UnitExitError{
		Component: "a/run",
		Err:       ErrA,
	}
	drained := outcomeView{
		Code:   ExitOK,
		State:  StateDraining,
		Reason: ReasonSignal,
		Level:  slog.LevelInfo,
		Event:  EventStartCanceled,
		Stage:  "b",
	}
	aborted := outcomeView{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: ReasonComponentExit,
	}
	failedAtB := outcomeView{
		Code:   ExitFailure,
		State:  StateAborting,
		Reason: ReasonStartFailed,
		Level:  slog.LevelError,
		Event:  EventStartFailed,
		Stage:  "b",
	}
	tests := []struct {
		Name string
		Args Observed
		Want outcomeView
	}{
		{
			Name: "a signal while serving drains with code 0",
			Args: Observed{
				Stage:  stageServing,
				Cause:  signaltest.ErrSignal,
				Signal: signaltest.ErrSignal,
			},
			Want: outcomeView{
				Code:   ExitOK,
				State:  StateDraining,
				Reason: ReasonSignal,
				Level:  slog.LevelInfo,
				Event:  EventSignal,
			},
		},
		{
			Name: "a signal during a start stage names the stage",
			Args: Observed{
				Stage:  "conn",
				Cause:  signaltest.ErrSignal,
				Signal: signaltest.ErrSignal,
			},
			Want: outcomeView{
				Code:   ExitOK,
				State:  StateDraining,
				Reason: ReasonSignal,
				Level:  slog.LevelInfo,
				Event:  EventStartCanceled,
				Stage:  "conn",
			},
		},
		{
			Name: "a unit exit aborts with code 1 and leaves the line to the supervisor",
			Args: Observed{
				Stage: "b",
				Cause: exit,
				Unit:  exit,
			},
			Want: aborted,
		},
		{
			Name: "a unit exit wins over a later signal",
			Args: Observed{
				Stage:  "b",
				Cause:  exit,
				Signal: signaltest.ErrSignal,
				Unit:   exit,
			},
			Want: aborted,
		},
		{
			Name: "a start step returning the unit exit adds no line",
			Args: Observed{
				Err:   exit,
				Stage: "b",
				Cause: exit,
				Unit:  exit,
			},
			Want: aborted,
		},
		{
			Name: "a start step canceled by the unit exit adds no line",
			Args: Observed{
				Err:   context.Canceled,
				Stage: "b",
				Cause: exit,
				Unit:  exit,
			},
			Want: aborted,
		},
		{
			Name: "an independent start failure next to a unit exit is a followup",
			Args: Observed{
				Err: &StageError{
					Stage: "b/step",
					Err:   ErrB,
				},
				Stage: "b",
				Cause: exit,
				Unit:  exit,
			},
			Want: outcomeView{
				Code:     ExitFailure,
				State:    StateAborting,
				Reason:   ReasonComponentExit,
				Level:    slog.LevelWarn,
				Event:    EventStartFailed,
				Stage:    "b/step",
				Followup: true,
			},
		},
		{
			Name: "a failed start step names its stage",
			Args: Observed{
				Err: &StageError{
					Stage: "http/listen",
					Err:   ErrB,
				},
				Stage: "http",
			},
			Want: outcomeView{
				Code:   ExitFailure,
				State:  StateAborting,
				Reason: ReasonStartFailed,
				Level:  slog.LevelError,
				Event:  EventStartFailed,
				Stage:  "http/listen",
			},
		},
		{
			Name: "a start step canceled by the signal is code 0",
			Args: Observed{
				Err:    context.Canceled,
				Stage:  "b",
				Cause:  signaltest.ErrSignal,
				Signal: signaltest.ErrSignal,
			},
			Want: drained,
		},
		{
			Name: "a moved checkpoint joined with the signal is code 0",
			Args: Observed{
				Err:    errors.Join(processing.ErrCheckpointMoved, signaltest.ErrSignal),
				Stage:  "b",
				Cause:  signaltest.ErrSignal,
				Signal: signaltest.ErrSignal,
			},
			Want: drained,
		},
		{
			Name: "a step deadline during a signal is a start failure",
			Args: Observed{
				Err:    context.DeadlineExceeded,
				Stage:  "b",
				Cause:  signaltest.ErrSignal,
				Signal: signaltest.ErrSignal,
			},
			Want: failedAtB,
		},
		{
			Name: "a cancel without a signal is a start failure",
			Args: Observed{
				Err:   context.Canceled,
				Stage: "b",
			},
			Want: failedAtB,
		},
		{
			Name: "a signal that did not end the start is unexplained",
			Args: Observed{
				Stage:  "b",
				Signal: signaltest.ErrSignal,
			},
			Want: outcomeView{
				Code:   ExitFailure,
				State:  StateAborting,
				Reason: ReasonUnexplained,
				Level:  slog.LevelError,
				Event:  EventStartFailed,
				Stage:  "b",
			},
		},
		{
			Name: "a stop nobody explains is code 1",
			Args: Observed{
				Stage: "b",
			},
			Want: outcomeView{
				Code:   ExitFailure,
				State:  StateAborting,
				Reason: ReasonUnexplained,
				Level:  slog.LevelError,
				Event:  EventStartFailed,
				Stage:  "b",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, viewOf(Classify(nil, &tt.Args))); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLateOutcome(t *testing.T) {
	tests := []struct {
		Name string
		Args error
		Want ExitCode
	}{
		{
			Name: "no late exit keeps code 0",
			Args: nil,
			Want: ExitOK,
		},
		{
			Name: "a late exit is code 1",
			Args: &UnitExitError{
				Component: "a/run",
				Err:       ErrA,
			},
			Want: ExitFailure,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, lateOutcome(&Outcome{}, tt.Args, nil, nil).Code); diff != "" {
				t.Errorf("code mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCodeOf(t *testing.T) {
	tests := []struct {
		Name string
		Args []StopFailure
		Want ExitCode
	}{
		{
			Name: "a clean stop is code 0",
			Args: nil,
			Want: ExitOK,
		},
		{
			Name: "one failed layer stop is code 1",
			Args: []StopFailure{
				{
					Layer: "a",
					Err:   ErrA,
				},
			},
			Want: ExitFailure,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, codeOf(tt.Args)); diff != "" {
				t.Errorf("code mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheStageOfAWrappedStageErrorWins(t *testing.T) {
	seen := &Observed{
		Err: errors.Join(
			ErrX,
			&StageError{
				Stage: "conn/dial",
				Err:   ErrB,
			},
		),
		Stage: "conn",
	}
	if diff := cmp.Diff("conn/dial", seen.FailedStage()); diff != "" {
		t.Errorf("stage mismatch (-want +got):\n%s", diff)
	}
}

func TestAnOutcomeWithoutAnEventWritesNoLine(t *testing.T) {
	logs := &logtest.Buffer{}
	Report(t.Context(), logtest.Logger(logs), &Outcome{
		Code: ExitFailure,
	})
	if diff := cmp.Diff("", logs.String()); diff != "" {
		t.Errorf("logged (-want +got):\n%s", diff)
	}
}

func errorAttrOf(outcome Outcome) any {
	for _, attr := range outcome.Attrs {
		if attr.Key == "error" {
			return attr.Value.Any()
		}
	}
	return "no error attr"
}

func TestTheStartFailureLogsTheStagesOwnError(t *testing.T) {
	tests := []struct {
		Name string
		Args Observed
		Want any
	}{
		{
			Name: "a stage error logs only its own error",
			Args: Observed{
				Err: &StageError{
					Stage: "b/step",
					Err:   ErrB,
				},
				Stage: "b",
			},
			Want: ErrB.Error(),
		},
		{
			Name: "a stage error joined with another keeps the other",
			Args: Observed{
				Err: errors.Join(
					&StageError{
						Stage: "b/step",
						Err:   ErrB,
					},
					ErrC,
				),
				Stage: "b",
			},
			Want: ErrB.Error() + "\n" + ErrC.Error(),
		},
		{
			Name: "a stage error behind another keeps its stage in the text",
			Args: Observed{
				Err: errors.Join(
					ErrX,
					&StageError{
						Stage: "b/step",
						Err:   ErrB,
					},
				),
				Stage: "b",
			},
			Want: ErrX.Error() + "\nb/step: " + ErrB.Error(),
		},
		{
			Name: "an error that only starts like the stage keeps its text",
			Args: Observed{
				Err:   fmt.Errorf("b: %w", ErrB),
				Stage: "b",
			},
			Want: "b: " + ErrB.Error(),
		},
		{
			Name: "a cause that only starts like the stage keeps its text",
			Args: Observed{
				Err: &StageError{
					Stage: "b/step",
					Err:   context.Canceled,
				},
				Signal: ErrX,
				Cause: fmt.Errorf(
					"b/step: %w",
					&StageError{
						Stage: "a",
						Err:   ErrA,
					},
				),
				Stage: "b",
			},
			Want: "b/step: a: " + ErrA.Error(),
		},
		{
			Name: "an unexplained stop names its cause",
			Args: Observed{
				Stage: "b",
				Cause: ErrA,
			},
			Want: ErrA.Error(),
		},
		{
			Name: "an unexplained stop without a cause logs no error",
			Args: Observed{
				Stage: "b",
			},
			Want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, errorAttrOf(Classify(nil, &tt.Args))); diff != "" {
				t.Errorf("error attr mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheNearestNamedNodeIsTheLeaseSource(t *testing.T) {
	stake := &StageError{
		Stage: "p0/stake",
		Err:   ErrLeaseGone,
	}
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a stage names its stage",
			args: stake,
			want: "p0/stake",
		},
		{
			name: "a unit exit names its component",
			args: &UnitExitError{
				Component: "p1/run",
				Err:       ErrLeaseGone,
			},
			want: "p1/run",
		},
		{
			name: "the inner node carrying the loss wins over the outer one",
			args: &UnitExitError{
				Component: "p1/run",
				Err:       stake,
			},
			want: "p0/stake",
		},
		{
			name: "a joined error names its node carrying the loss",
			args: errors.Join(ErrA, fmt.Errorf("wrapped: %w", stake)),
			want: "p0/stake",
		},
		{
			name: "an unnamed error has no source",
			args: ErrLeaseGone,
		},
		{
			name: "a named node beside an unnamed loss is not its source",
			args: errors.Join(&StageError{
				Stage: "p2/serve",
				Err:   ErrA,
			}, ErrLeaseGone),
		},
		{
			name: "a wrapper names the stage it wraps",
			args: fmt.Errorf("stopping: %w", stake),
			want: "p0/stake",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, nearestSourceOf(tt.args)); diff != "" {
				t.Errorf("nearest source mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
