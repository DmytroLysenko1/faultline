package tokensrun

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestEveryTokenFailureNamesItsNextStep(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a token that may be live",
			args: &tokenadmin.LiveTokenError{
				ID:  "announced12",
				Err: tokenadmin.ErrLiveTokenNotShown,
			},
			want: "faultline tokens: issued ingest token was not shown and may be live\n" +
				"the token may be live: run faultline tokens revoke announced12, then faultline tokens list",
		},
		{
			name: "a missing bucket",
			args: tokens.ErrBucketMissing,
			want: "faultline tokens: token bucket missing\nrun faultline tokens init to create the token bucket",
		},
		{
			name: "a bucket that needs recreating",
			args: tokens.ErrNeedsRecreate,
			want: "faultline tokens: token bucket drift cannot be fixed in place\n" +
				"follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "an irreversible bucket",
			args: tokens.ErrIrreversible,
			want: "faultline tokens: token bucket denies purge or is sealed\n" +
				"follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "a drifted bucket",
			args: tokens.ErrBucketDrift,
			want: "faultline tokens: token bucket configuration drifted\n" + tokens.Hint(tokens.ErrBucketDrift),
		},
		{
			name: "an unknown id",
			args: tokenadmin.ErrUnknownToken,
			want: "faultline tokens: unknown or already revoked ingest token id\ncheck faultline tokens list",
		},
		{
			name: "anything else",
			args: tokenadmin.ErrStoreUnavailable,
			want: "faultline tokens: ingest token store unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, err := refusal(t.Context(), tt.args, "")

			difftest.Assert(t, "code, the cause and the report", []any{rolestack.ExitFailure, true, tt.want}, []any{
				code,
				errors.Is(err, tt.args),
				err.Error(),
			})
		})
	}
}

func TestARefusalWithANATSHintAndATokensHintShowsTheNATSHint(t *testing.T) {
	code, err := refusal(t.Context(), errors.Join(natsjs.ErrPayloadLimit, tokens.ErrBucketMissing), "")

	difftest.Assert(t, "code and report", []any{
		rolestack.ExitConfig,
		"faultline tokens: nats max_payload is below the journal record limit\ntoken bucket missing\n" +
			"raise max_payload on the NATS server to the need the error names",
	}, []any{
		code,
		err.Error(),
	})
}

type closedConn struct {
	err error
}

func (c closedConn) Close(context.Context) error {
	return c.err
}

func TestAFailedCloseOnlyAddsANote(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a closed connection",
			want: "",
		},
		{
			name: "a close past its budget",
			args: context.DeadlineExceeded,
			want: "close the NATS connection: context deadline exceeded\n",
		},
		{
			name: "a link closed by force",
			args: &natsjs.CutError{
				Links: []natsjs.CutLink{
					{
						Role:   "publish",
						Reason: natsjs.CutUnanswered,
					},
				},
			},
			want: "close the NATS connection: nats links closed by force: publish: nats did not end the connection in time\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer

			err := closeConn(t.Context(), closedConn{
				err: tt.args,
			}, &stderr)

			difftest.Assert(t, "error and stderr", []any{nil, tt.want}, []any{err, stderr.String()})
		})
	}
}
