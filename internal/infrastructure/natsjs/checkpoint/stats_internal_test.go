package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

func TestTheLastFailureNamesItsStageAndTheClassOfItsCause(t *testing.T) {
	tests := []struct {
		name string
		args func(stats *counters)
		want string
	}{
		{
			name: "nothing failed",
			args: func(*counters) {},
		},
		{
			name: "a failed cycle",
			args: func(stats *counters) {
				stats.fail(failVerify, errFromServer)
			},
			want: "verify",
		},
		{
			name: "an upload into a full bucket",
			args: func(stats *counters) {
				stats.fail(failUpload, &natsjs.PublishError{
					Reason: natsjs.ReasonStreamFull,
					Cause:  errFromServer,
				})
			},
			want: "upload/bucket_full",
		},
		{
			name: "an upload without an answer",
			args: func(stats *counters) {
				stats.fail(failUpload, fmt.Errorf("chunk 3: %w", context.DeadlineExceeded))
			},
			want: "upload/timeout",
		},
		{
			name: "an upload acknowledged by another stream",
			args: func(stats *counters) {
				stats.fail(failUpload, fmt.Errorf("chunk 3: %w", errForeignAck))
			},
			want: "upload/foreign_stream",
		},
		{
			name: "a pointer swap without an answer",
			args: func(stats *counters) {
				stats.fail(failCAS, fmt.Errorf("%w: %w", errCASUnknown, context.DeadlineExceeded))
			},
			want: "cas/timeout",
		},
		{
			name: "the last of two failures",
			args: func(stats *counters) {
				stats.fail(failVerify, errFromServer)
				stats.fail(failNameCollision, errNameCollision)
			},
			want: "name_collision",
		},
		{
			name: "the lease lost for good",
			args: func(stats *counters) {
				stats.terminate(errors.Join(errLeaseLost, errFromServer))
			},
			want: "lease_lost",
		},
		{
			name: "a pointer of another writer",
			args: func(stats *counters) {
				stats.terminate(fmt.Errorf("swap: %w", errPointerForeign))
			},
			want: "pointer_foreign",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stats counters

			tt.args(&stats)

			if diff := cmp.Diff(tt.want, stats.snapshot(testEpoch, 0).LastFailure); diff != "" {
				t.Errorf("last failure (-want +got):\n%s", diff)
			}
		})
	}
}
