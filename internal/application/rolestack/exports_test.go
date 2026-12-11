package rolestack_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

var (
	errRefused = errors.New("refused")
	errClosed  = errors.New("closed")
)

func TestAFailedStageReportsTheHintItCarries(t *testing.T) {
	tests := []struct {
		name string
		args error
		want []map[string]any
	}{
		{
			name: "a stage with a hint",
			args: &rolestack.StageError{
				Stage: "conn/dial",
				Err:   errRefused,
				Hint:  "open the port",
			},
			want: []map[string]any{
				{
					"level": logtest.LevelError,
					"msg":   rolestack.EventStartFailed,
					"stage": "conn/dial",
					"error": "refused",
					"hint":  "open the port",
				},
			},
		},
		{
			name: "a stage without a hint",
			args: &rolestack.StageError{
				Stage: "conn/dial",
				Err:   errRefused,
			},
			want: []map[string]any{
				{
					"level": logtest.LevelError,
					"msg":   rolestack.EventStartFailed,
					"stage": "conn/dial",
					"error": "refused",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			outcome := rolestack.Classify(nil, &rolestack.Observed{
				Err:   tt.args,
				Stage: "starting",
			})

			rolestack.Report(t.Context(), logtest.Logger(logs), &outcome)

			got := logtest.Picked(logs.Records(t), "level", "msg", "stage", "error", "hint")
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("report (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWithoutSentinelDropsOnlyTheNormalEnd(t *testing.T) {
	tests := []struct {
		name    string
		args    error
		wantErr error
	}{
		{
			name: "no error",
		},
		{
			name: "the normal end",
			args: errClosed,
		},
		{
			name: "the normal end wrapped",
			args: fmt.Errorf("serve: %w", errClosed),
		},
		{
			name:    "another error",
			args:    errRefused,
			wantErr: errRefused,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := rolestack.WithoutSentinel(tt.args, errClosed)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

type namedValue struct {
	Key   string
	Value string
}

func TestCauseAfterStageDropsOnlyItsOwnStagePrefix(t *testing.T) {
	type args struct {
		stage string
		err   error
	}
	tests := []struct {
		name string
		args args
		want namedValue
	}{
		{
			name: "a failure of the same stage",
			args: args{
				stage: "conn/dial",
				err: &rolestack.StageError{
					Stage: "conn/dial",
					Err:   errRefused,
				},
			},
			want: namedValue{
				Key:   "cause",
				Value: "refused",
			},
		},
		{
			name: "a failure of another stage",
			args: args{
				stage: "provision",
				err: &rolestack.StageError{
					Stage: "conn/dial",
					Err:   errRefused,
				},
			},
			want: namedValue{
				Key:   "cause",
				Value: "conn/dial: refused",
			},
		},
		{
			name: "an error outside any stage",
			args: args{
				stage: "conn/dial",
				err:   errRefused,
			},
			want: namedValue{
				Key:   "cause",
				Value: "refused",
			},
		},
		{
			name: "no error",
			args: args{
				stage: "conn/dial",
			},
			want: namedValue{
				Key:   "cause",
				Value: "<nil>",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			attr := rolestack.CauseAfterStage(tt.args.stage, tt.args.err)

			got := namedValue{
				Key:   attr.Key,
				Value: attr.Value.String(),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("cause (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAStackListsTheContributionsOfEveryLayerInOrder(t *testing.T) {
	stack := &rolestack.Stack{
		Layers: []rolestack.Layer{
			{
				Name: "nats",
				Contributions: func() []membudget.Contribution {
					return []membudget.Contribution{
						{
							Name:  "conn",
							Bytes: 1 << 20,
						},
					}
				},
			},
			{
				Name: "api",
			},
			{
				Name: "partition",
				Contributions: func() []membudget.Contribution {
					return []membudget.Contribution{
						{
							Name:  "journal",
							Bytes: 8 << 20,
						},
						{
							Name:  "sketch",
							Bytes: 2 << 20,
						},
					}
				},
			},
		},
	}

	got := stack.Contributions()

	want := []membudget.Contribution{
		{
			Name:  "conn",
			Bytes: 1 << 20,
		},
		{
			Name:  "journal",
			Bytes: 8 << 20,
		},
		{
			Name:  "sketch",
			Bytes: 2 << 20,
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("contributions (-want +got):\n%s", diff)
	}
}
