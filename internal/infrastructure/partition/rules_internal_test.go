package partition

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	resumeStage   = "p0/resume"
	unitStage     = "p0"
	servingStage  = "serving"
	movedAttempts = 3
)

var errTerminated = errors.New("terminated")

type verdict struct {
	Code   rolestack.ExitCode
	Reason string
	Event  string
	Attrs  map[string]any
	Hint   string
}

func verdictOf(seen *rolestack.Observed) verdict {
	outcome := rolestack.Classify(Rules(), seen)
	return verdict{
		Code:   outcome.Code,
		Reason: outcome.Reason,
		Event:  outcome.Event,
		Attrs:  logtest.AttrValues(outcome.Attrs),
		Hint:   outcome.Hint,
	}
}

func atResume(err error) *rolestack.StageError {
	return &rolestack.StageError{
		Stage: resumeStage,
		Err:   err,
	}
}

func TestARestoreFailureExitsWithOneAndNamesWhatToDo(t *testing.T) {
	type args struct {
		seen *rolestack.Observed
	}
	tests := []struct {
		name    string
		args    args
		want    verdict
		wantErr error
	}{
		{
			name: "a discardable checkpoint names its discard hint",
			args: args{
				seen: &rolestack.Observed{
					Err: atResume(&RestoreError{
						Err:         processing.ErrCheckpointUnusable,
						Attempts:    1,
						Discardable: true,
						Hint:        "RECOVERY_VARIABLE=discard:p0:" + testCheckpointName,
					}),
					Stage: unitStage,
				},
			},
			want: verdict{
				Code:   rolestack.ExitFailure,
				Reason: rolestack.ReasonStartFailed,
				Event:  "checkpoint.restore_failed",
				Attrs: map[string]any{
					"stage":       "p0/resume",
					"cause":       "checkpoint cannot start the partition",
					"discardable": true,
					"attempts":    int64(1),
				},
				Hint: "RECOVERY_VARIABLE=discard:p0:" + testCheckpointName,
			},
		},
		{
			name: "a moved checkpoint cannot be discarded and counts its attempts",
			args: args{
				seen: &rolestack.Observed{
					Err: atResume(&RestoreError{
						Err:      processing.ErrCheckpointMoved,
						Attempts: movedAttempts,
					}),
					Stage: unitStage,
				},
			},
			want: verdict{
				Code:   rolestack.ExitFailure,
				Reason: rolestack.ReasonStartFailed,
				Event:  "checkpoint.restore_failed",
				Attrs: map[string]any{
					"stage":       "p0/resume",
					"cause":       processing.ErrCheckpointMoved.Error(),
					"discardable": false,
					"attempts":    int64(3),
				},
			},
		},
		{
			name: "a restore that ran out of its budget says so",
			args: args{
				seen: &rolestack.Observed{
					Err: errors.Join(atResume(&RestoreError{
						Err:      errors.Join(processing.ErrCheckpointUnavailable, context.DeadlineExceeded),
						Attempts: 1,
					}), errRestoreTimeout),
					Stage: unitStage,
				},
			},
			want: verdict{
				Code:   rolestack.ExitFailure,
				Reason: rolestack.ReasonStartFailed,
				Event:  "checkpoint.restore_failed",
				Attrs: map[string]any{
					"stage": "p0/resume",
					"cause": "checkpoint store unavailable\ncontext deadline exceeded\n" +
						"partition restore did not finish within its budget",
					"discardable": false,
					"attempts":    int64(1),
				},
			},
		},
		{
			name: "a restore timeout outside the resume is a start failure, not a signal",
			args: args{
				seen: &rolestack.Observed{
					Err:   errors.Join(atResume(context.DeadlineExceeded), errRestoreTimeout),
					Stage: unitStage,
				},
			},
			want: verdict{
				Code:   rolestack.ExitFailure,
				Reason: rolestack.ReasonStartFailed,
				Event:  rolestack.EventStartFailed,
				Attrs: map[string]any{
					"stage": "p0/resume",
					"error": "context deadline exceeded\npartition restore did not finish within its budget",
				},
			},
		},
		{
			name: "a restore canceled by a signal exits cleanly",
			args: args{
				seen: &rolestack.Observed{
					Err: atResume(&RestoreError{
						Err:      context.Canceled,
						Attempts: 1,
					}),
					Stage:  unitStage,
					Signal: errTerminated,
					Cause:  errTerminated,
				},
			},
			want: verdict{
				Code:   rolestack.ExitOK,
				Reason: "signal",
				Event:  "lifecycle.start_canceled",
				Attrs: map[string]any{
					"stage": "p0/resume",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "outcome", tt.want, verdictOf(tt.args.seen))
		})
	}
}

func TestTheLeaseLineNamesTheLayerOfItsPartition(t *testing.T) {
	type args struct {
		partition uint16
	}
	type want struct {
		Layer      string
		Components []string
		Partition  string
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "the only partition",
			args: args{
				partition: 0,
			},
			want: want{
				Layer:      "p0",
				Components: []string{"p0/lease", "p0/pipeline", "p0/checkpoint"},
				Partition:  "p0",
			},
		},
		{
			name: "a later partition",
			args: args{
				partition: laterPartition,
			},
			want: want{
				Layer:      "p7",
				Components: []string{"p7/lease", "p7/pipeline", "p7/checkpoint"},
				Partition:  "p7",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layer := newUnit(&Config{
				Options: Options{
					Partition:          tt.args.partition,
					Limits:             topologytest.Limits(),
					CheckpointInterval: testCheckpointEvery,
				},
				Clock: clock.System{},
			}, nil, nil, nil).layer()
			exit := &rolestack.UnitExitError{
				Component: layer.Components[0],
				Err:       fmt.Errorf("renew: %w", ownership.ErrLeaseLost),
			}
			outcome := rolestack.Classify(layer.Rules, &rolestack.Observed{
				Stage: servingStage,
				Cause: exit,
				Unit:  exit,
			})
			got := want{
				Layer:      layer.Name,
				Components: layer.Components,
				Partition:  logtest.AttrValue(outcome.Attrs, "partition"),
			}
			difftest.Assert(t, "layer and lease.lost", tt.want, got)
		})
	}
}
