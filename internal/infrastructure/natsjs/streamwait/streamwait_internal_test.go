package streamwait

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

var errOther = errors.New("other")

type waitArgs struct {
	verified natsjs.Verification
	err      error
}

type waitWant struct {
	Reason  string
	Waiting bool
}

func TestAStreamWaitOnlyKeepsWaitingOnWhatProvisionOrTimeFixes(t *testing.T) {
	repairable := natsjs.Verification{
		Blocking: []natsjs.Drift{
			{
				Field: "stream",
			},
		},
	}
	tests := []struct {
		name string
		args waitArgs
		want waitWant
	}{
		{
			name: "a drift provision repairs waits for the streams",
			args: waitArgs{
				verified: repairable,
				err:      fmt.Errorf("verify: %w", natsjs.ErrStreamDrift),
			},
			want: waitWant{
				Reason:  ReasonStreamsNotReady,
				Waiting: true,
			},
		},
		{
			name: "a drift provision cannot repair ends the wait",
			args: waitArgs{
				err: fmt.Errorf("verify: %w", natsjs.ErrStreamDrift),
			},
		},
		{
			name: "a missing checkpoint bucket waits for the streams",
			args: waitArgs{
				err: fmt.Errorf("open: %w", checkpoint.ErrNotProvisioned),
			},
			want: waitWant{
				Reason:  ReasonStreamsNotReady,
				Waiting: true,
			},
		},
		{
			name: "a missing lease bucket waits for the streams",
			args: waitArgs{
				err: fmt.Errorf("open: %w", lease.ErrNotProvisioned),
			},
			want: waitWant{
				Reason:  ReasonStreamsNotReady,
				Waiting: true,
			},
		},
		{
			name: "a timeout waits for JetStream",
			args: waitArgs{
				err: fmt.Errorf("verify: %w", context.DeadlineExceeded),
			},
			want: waitWant{
				Reason:  ReasonJetStreamUnavailable,
				Waiting: true,
			},
		},
		{
			name: "any other error ends the wait",
			args: waitArgs{
				err: errOther,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, waiting := streamWaitOf(tt.args.verified, tt.args.err)

			got := waitWant{
				Reason:  reason,
				Waiting: waiting,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("wait (-want +got):\n%s", diff)
			}
		})
	}
}
