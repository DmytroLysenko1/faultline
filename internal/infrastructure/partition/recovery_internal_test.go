package partition

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	testCheckpointName = "FLALVKZUWZFDM3XNJWSSR3FHYQ"
	libCheckpointName  = "bT8fKzQ0vXa3RmNs19uLwE"
	laterPartition     = 7
	answeredFirstSeq   = 42
	smallFirstSeq      = 3
	secondPartition    = 1
)

func TestADiscardTargetSurvivesItsOwnHint(t *testing.T) {
	type args struct {
		target processing.DiscardTarget
	}
	tests := []struct {
		name    string
		args    args
		want    *processing.DiscardTarget
		wantErr error
	}{
		{
			name: "a checkpoint",
			args: args{
				target: processing.DiscardTarget{
					Checkpoint: testCheckpointName,
				},
			},
			want: &processing.DiscardTarget{
				Checkpoint: testCheckpointName,
			},
		},
		{
			name: "a checkpoint put by hand with the nats client",
			args: args{
				target: processing.DiscardTarget{
					Checkpoint: libCheckpointName,
				},
			},
			want: &processing.DiscardTarget{
				Checkpoint: libCheckpointName,
			},
		},
		{
			name: "an empty stream",
			args: args{
				target: processing.DiscardTarget{},
			},
			want: &processing.DiscardTarget{},
		},
		{
			name: "a large first sequence",
			args: args{
				target: processing.DiscardTarget{
					FirstSeq: math.MaxUint64,
				},
			},
			want: &processing.DiscardTarget{
				FirstSeq: math.MaxUint64,
			},
		},
		{
			name: "a later partition",
			args: args{
				target: processing.DiscardTarget{
					Partition: laterPartition,
					FirstSeq:  smallFirstSeq,
				},
			},
			want: &processing.DiscardTarget{
				Partition: laterPartition,
				FirstSeq:  smallFirstSeq,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRecovery(formatRecovery(tt.args.target), tt.args.target.Partition)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "round trip", tt.want, got)
		})
	}
}

func TestARecoveryTheProcessorCannotDiscardIsRefused(t *testing.T) {
	type args struct {
		partition uint16
		raw       string
	}
	tests := []struct {
		name    string
		args    args
		want    *processing.DiscardTarget
		wantErr error
	}{
		{
			name: "nothing set",
			args: args{
				raw: "",
			},
		},
		{
			name: "two parts",
			args: args{
				raw: "discard:p0",
			},
			wantErr: errRecoveryShape,
		},
		{
			name: "four parts",
			args: args{
				raw: "discard:p0:none@1:x",
			},
			wantErr: errRecoveryShape,
		},
		{
			name: "another verb",
			args: args{
				raw: "keep:p0:none@1",
			},
			wantErr: errRecoveryShape,
		},
		{
			name: "another partition",
			args: args{
				raw: "discard:p1:none@1",
			},
			wantErr: errRecoveryPartition,
		},
		{
			name: "the partition this processor owns",
			args: args{
				partition: secondPartition,
				raw:       "discard:p1:none@42",
			},
			want: &processing.DiscardTarget{
				Partition: secondPartition,
				FirstSeq:  answeredFirstSeq,
			},
		},
		{
			name: "the first partition named to another processor",
			args: args{
				partition: secondPartition,
				raw:       "discard:p0:none@42",
			},
			wantErr: errRecoveryPartition,
		},
		{
			name: "a short name",
			args: args{
				raw: "discard:p0:ABC",
			},
			wantErr: errRecoveryCheckpoint,
		},
		{
			name: "a lower-case name",
			args: args{
				raw: "discard:p0:" + strings.ToLower(testCheckpointName),
			},
			wantErr: errRecoveryCheckpoint,
		},
		{
			name: "a sequence that is not a number",
			args: args{
				raw: "discard:p0:none@x",
			},
			wantErr: errRecoveryShape,
		},
		{
			name: "a negative sequence",
			args: args{
				raw: "discard:p0:none@-1",
			},
			wantErr: errRecoveryShape,
		},
		{
			name: "a checkpoint of the only partition",
			args: args{
				raw: "discard:p0:" + testCheckpointName,
			},
			want: &processing.DiscardTarget{
				Checkpoint: testCheckpointName,
			},
		},
		{
			name: "the first sequence of the only partition",
			args: args{
				raw: "discard:p0:none@42",
			},
			want: &processing.DiscardTarget{
				FirstSeq: answeredFirstSeq,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := Options{
				Partition: tt.args.partition,
			}
			got, err := options.ParseRecovery(tt.args.raw)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ParseRecovery(%q) err = %v, want %v", tt.args.raw, err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("ParseRecovery(%q) = %v, want a config refusal exactly when the value is refused", tt.args.raw, err)
			}
			difftest.Assert(t, "target", tt.want, got)
		})
	}
}

func TestTheDiscardHintNamesTheCheckpointOrTheFirstSequence(t *testing.T) {
	type args struct {
		target *processing.DiscardTarget
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "a checkpoint",
			args: args{
				target: &processing.DiscardTarget{
					Checkpoint: "N",
				},
			},
			want: "RECOVERY_VARIABLE=discard:p0:N",
		},
		{
			name: "no checkpoint",
			args: args{
				target: &processing.DiscardTarget{
					FirstSeq: answeredFirstSeq,
				},
			},
			want: "RECOVERY_VARIABLE=discard:p0:none@42",
		},
		{
			name: "a later partition",
			args: args{
				target: &processing.DiscardTarget{
					Partition:  laterPartition,
					Checkpoint: testCheckpointName,
				},
			},
			want: "RECOVERY_VARIABLE=discard:p7:" + testCheckpointName,
		},
		{
			name: "no target",
			args: args{},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "hint", tt.want, new(testOptions(t)).recoveryHint(tt.args.target, topology.ErrCheckpointCorrupt))
		})
	}
}

func TestARestoreRefusedByASettingAdvisesToPutItBackBeforeADiscard(t *testing.T) {
	const discard = ", the saved graph is kept; " +
		"only to start with an empty graph set RECOVERY_VARIABLE=discard:p0:FLALVKZUWZFDM3XNJWSSR3FHYQ"
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a lowered limit",
			args: &topology.LimitsError{
				Changes: []topology.LimitChange{
					{
						Field: traffic.FieldMaxNodes,
						Now:   "99",
						Saved: "100",
					},
				},
			},
			want: "put NODES_VARIABLE back to at least 100" + discard,
		},
		{
			name: "a changed window and a lowered limit without a variable",
			args: &topology.LimitsError{
				Changes: []topology.LimitChange{
					{
						Field: stream.FieldSize,
						Now:   "20s",
						Saved: "10s",
						Exact: true,
					},
					{
						Field: traffic.FieldMaxSeries,
						Now:   "1",
						Saved: "2",
					},
				},
			},
			want: "put WINDOW_VARIABLE back to 10s and traffic.MaxSeries back to at least 2" + discard,
		},
		{
			name: "a checkpoint of a newer image",
			args: topology.ErrCheckpointNewer,
			want: "start the newer image that wrote the checkpoint" + discard,
		},
		{
			name: "an object above the size the current limits allow",
			args: processing.ErrCheckpointAboveLimits,
			want: "put the graph limits back to their values of the last good start" + discard,
		},
		{
			name: "a damaged checkpoint",
			args: topology.ErrCheckpointCorrupt,
			want: "RECOVERY_VARIABLE=discard:p0:FLALVKZUWZFDM3XNJWSSR3FHYQ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := testOptions(t)
			cause := fmt.Errorf("restore partition 0: %w", errors.Join(processing.ErrCheckpointUnusable, tt.args))

			got := options.recoveryHint(&processing.DiscardTarget{
				Checkpoint: testCheckpointName,
			}, cause)

			difftest.Assert(t, "hint", tt.want, got)
		})
	}
}
