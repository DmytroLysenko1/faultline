package processing_test

import (
	"errors"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
)

var errNotACheckpointFault = errors.New("network unreachable")

func TestAResumeThatRefusedATargetLetsTheOperatorDiscardWhateverFailedNext(t *testing.T) {
	type args struct {
		refused *processing.DiscardTarget
		err     error
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "a refused target makes any failure discardable",
			args: args{
				refused: &processing.DiscardTarget{},
				err:     errNotACheckpointFault,
			},
			want: true,
		},
		{
			name: "without a refused target an unusable checkpoint stays discardable",
			args: args{
				err: processing.ErrCheckpointUnusable,
			},
			want: true,
		},
		{
			name: "without a refused target a moved pointer is not discardable",
			args: args{
				err: processing.ErrCheckpointMoved,
			},
		},
		{
			name: "without a refused target any other failure is not discardable",
			args: args{
				err: errNotACheckpointFault,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resumed := &processing.Resumed{
				Refused: tt.args.refused,
			}
			if diff := gocmp.Diff(tt.want, resumed.Discardable(tt.args.err)); diff != "" {
				t.Errorf("Discardable (-want +got):\n%s", diff)
			}
		})
	}
}
