package tokens

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
)

type timingsWant struct {
	Margin   bool
	Visible  time.Duration
	Settle   time.Duration
	Revoked  string
	Accepted string
}

func TestAClientSwitchesOnlyAfterEveryIngesterSeesTheSettledToken(t *testing.T) {
	want := timingsWant{
		Margin:   true,
		Visible:  22 * time.Second,
		Settle:   7 * time.Second,
		Revoked:  "every ingester refuses it within 22s while NATS is reachable",
		Accepted: "every ingester accepts it within 22s while NATS is reachable; switch clients after 30s",
	}

	got := timingsWant{
		Margin:   clientSwitchAfter-visibleWithin()-settleTime >= time.Second,
		Visible:  visibleWithin(),
		Settle:   adminBudget().Settle,
		Revoked:  revokedWithin(),
		Accepted: acceptedWithin(),
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("token timings (-want +got):\n%s", diff)
	}
}

func TestEveryTokenRefusalNamesItsRunbookStep(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a missing bucket",
			args: fmt.Errorf("open: %w", ErrBucketMissing),
			want: "run faultline tokens init to create the token bucket",
		},
		{
			name: "a bucket that needs recreating",
			args: fmt.Errorf("init: %w", ErrNeedsRecreate),
			want: "follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "an irreversible bucket change",
			args: fmt.Errorf("init: %w", ErrIrreversible),
			want: "follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "a drifted bucket",
			args: fmt.Errorf("open: %w", ErrBucketDrift),
			want: "run faultline tokens init to reconcile the token bucket; " +
				"if it reports that the bucket needs recreating, follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "an unknown token",
			args: fmt.Errorf("revoke: %w", tokenadmin.ErrUnknownToken),
			want: "check faultline tokens list",
		},
		{
			name: "an issued token that was not shown",
			args: fmt.Errorf("issue: %w", &tokenadmin.LiveTokenError{
				ID:  "announced12",
				Err: tokenadmin.ErrLiveTokenNotShown,
			}),
			want: "the token may be live: run faultline tokens revoke announced12, then faultline tokens list",
		},
		{
			name: "the not-shown sentinel without the token id",
			args: fmt.Errorf("issue: %w", tokenadmin.ErrLiveTokenNotShown),
			want: "the token may be live: run faultline tokens list, then faultline tokens revoke <id>",
		},
		{
			name: "a refusal of another kind",
			args: errors.New("nats: permissions violation"),
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, Hint(tt.args)); diff != "" {
				t.Errorf("hint (-want +got):\n%s", diff)
			}
		})
	}
}
