package natsexit_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	stage                    = "provision"
	eventAuthNotRequired     = "nats.auth_not_required"
	eventAuthProbeUnresolved = "nats.auth_probe_unresolved"
	unresolvedSubject        = "$JS.API.STREAM.CREATE.x"
	eventPayloadLimit        = "nats.payload_limit"
	eventTopologyDrift       = "nats.topology_drift"
	hintSystemAccountMissing = "enable the system account"
	hintAuthProbeUnresolved  = "every configured NATS URL must answer a dial without identity and the user needs publish " +
		"on $SYS.REQ.USER.INFO; a restart repeats the proof"
	hintMaxPayload      = "raise max_payload on the NATS server to the need the error names"
	hintTopologyDrift   = "run faultline provision; immutable fields — runbook streams: changing partitions or replicas"
	hintProbeUnresolved = "NATS did not answer the write probe on this link within 2s; in a cluster " +
		"the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; a pod restart repeats the probe"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type verdict struct {
	Found bool
	Code  rolestack.ExitCode
	Level slog.Level
	Event string
	Hint  string
}

func verdictOf(outcome rolestack.Outcome, found bool) verdict {
	return verdict{
		Found: found,
		Code:  outcome.Code,
		Level: outcome.Level,
		Event: outcome.Event,
		Hint:  outcome.Hint,
	}
}

func renderedVerdict(t *testing.T, stage string, err error) verdict {
	t.Helper()
	logs := &logtest.Buffer{}
	rendering := &natsexit.Rendering{
		Stage:          stage,
		InboxPrefixEnv: rolestacktest.InboxPrefixVariable,
		Logger:         logtest.Logger(logs),
	}

	code, refusal := natsexit.Render(t.Context(), err, rendering)

	got := verdict{
		Code: code,
	}
	records := logs.Records(t)
	if refusal != nil || len(records) == 0 {
		return got
	}
	var level slog.Level
	if levelErr := level.UnmarshalText([]byte(fmt.Sprint(records[0]["level"]))); levelErr != nil {
		t.Fatalf("log level: %v", levelErr)
	}
	got.Found = true
	got.Level = level
	got.Event = fmt.Sprint(records[0]["msg"])
	got.Hint = fmt.Sprint(records[0]["hint"])
	return got
}

func TestOnlyAProvedRefusalExitsAsARefusal(t *testing.T) {
	tests := []struct {
		name string
		args error
		want verdict
	}{
		{
			name: "a refusal sentinel outside the auth proof",
			args: natsjs.ErrAnonymousAdmitted,
			want: verdict{
				Code: rolestack.ExitFailure,
			},
		},
		{
			name: "a refusal the auth proof named",
			args: &natsjs.AuthError{
				At:  "publish",
				Err: natsjs.ErrAnonymousAdmitted,
			},
			want: verdict{
				Found: true,
				Code:  rolestack.ExitConfig,
				Level: slog.LevelError,
				Event: eventAuthNotRequired,
				Hint:  "give every NATS client an identity and no no_auth_user: hack/natsaccounts",
			},
		},
		{
			name: "an auth proof that could not decide",
			args: &natsjs.AuthError{
				At:  "publish",
				Err: context.DeadlineExceeded,
			},
			want: verdict{
				Found: true,
				Code:  rolestack.ExitFailure,
				Level: slog.LevelError,
				Event: eventAuthProbeUnresolved,
				Hint:  hintAuthProbeUnresolved,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := renderedVerdict(t, stage, tt.args)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAScopeReadWithoutASystemAccountNamesTheSystemAccount(t *testing.T) {
	failure := &natsjs.WriteProbeError{
		Link: "feed",
		Err:  fmt.Errorf("%w: %w", natsjs.ErrProbeScope, natsjs.ErrNoSystemAccount),
	}

	got := renderedVerdict(t, "conn/write_probe", failure)

	want := verdict{
		Found: true,
		Code:  rolestack.ExitConfig,
		Level: slog.LevelError,
		Event: rolestacktest.EventWriteProbeUnresolved,
		Hint:  hintSystemAccountMissing,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("outcome (-want +got):\n%s", diff)
	}
}

func TestTheAuthProofDecidesBeforeTheWriteProbeWhenBothLackTheSystemAccount(t *testing.T) {
	both := errors.Join(
		&natsjs.AuthError{
			At:  "publish",
			Err: natsjs.ErrNoSystemAccount,
		},
		&natsjs.WriteProbeError{
			Link: "feed",
			Err:  natsjs.ErrNoSystemAccount,
		},
	)

	got := renderedVerdict(t, stage, both)

	want := verdict{
		Found: true,
		Code:  rolestack.ExitConfig,
		Level: slog.LevelError,
		Event: eventAuthNotRequired,
		Hint:  hintSystemAccountMissing,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("outcome (-want +got):\n%s", diff)
	}
}

func TestACallerChangingTheRulesItGotLeavesTheNextOutcomeAlone(t *testing.T) {
	clear(natsexit.Rules(rolestacktest.InboxPrefixVariable))
	refused := &natsjs.AuthError{
		At:  "publish",
		Err: natsjs.ErrNoSystemAccount,
	}

	got := renderedVerdict(t, stage, refused)

	want := verdict{
		Found: true,
		Code:  rolestack.ExitConfig,
		Level: slog.LevelError,
		Event: eventAuthNotRequired,
		Hint:  hintSystemAccountMissing,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("outcome (-want +got):\n%s", diff)
	}
}

func TestAGuardProbeThatCouldNotDecideOnlyWarns(t *testing.T) {
	tests := []struct {
		name string
		args error
		want verdict
	}{
		{
			name: "a clean probe",
		},
		{
			name: "an unanswered probe",
			args: &natsjs.WriteProbeError{
				Link:       "feed",
				Unresolved: []string{"$JS.API.STREAM.CREATE.x"},
				Err:        context.DeadlineExceeded,
			},
			want: verdict{
				Found: true,
				Code:  rolestack.ExitFailure,
				Level: slog.LevelWarn,
				Event: rolestacktest.EventWriteProbeUnresolved,
				Hint:  hintProbeUnresolved,
			},
		},
		{
			name: "an open write",
			args: &natsjs.WriteProbeError{
				Link: "feed",
				Open: []string{"$JS.API.STREAM.CREATE.x"},
				Err:  natsjs.ErrWriteNotDenied,
			},
			want: verdict{
				Found: true,
				Code:  rolestack.ExitConfig,
				Level: slog.LevelError,
				Event: selfalert.NATSWriteNotDenied,
				Hint: "the NATS user of this link may call the listed subjects; its rights must deny them " +
					"(JetStream API calls that change or destroy streams, consumers, messages or the token bucket, " +
					"and server monitoring); take the rights from the generator output (hack/natsaccounts); " +
					"new accounts hide the journal, the checkpoints and the tokens until the previous files are put back",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := verdictOf(natsexit.GuardOutcome(tt.args, rolestacktest.InboxPrefixVariable))

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("guard outcome (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEachAdmitStepNamesItsStage(t *testing.T) {
	got := []string{
		natsexit.Stage(natsjs.StepProveAuth),
		natsexit.Stage(natsjs.StepCheckDenied),
	}

	if diff := cmp.Diff([]string{"conn/dial", "conn/write_probe"}, got); diff != "" {
		t.Errorf("stages (-want +got):\n%s", diff)
	}
}

func TestADriftFailsTheStartOnlyWhenNoSignalStoppedIt(t *testing.T) {
	drift := verdict{
		Found: true,
		Code:  rolestack.ExitConfig,
		Level: slog.LevelError,
		Event: eventTopologyDrift,
		Hint:  hintTopologyDrift,
	}
	tests := []struct {
		name string
		args *rolestack.Observed
		want verdict
	}{
		{
			name: "a stream drift",
			args: &rolestack.Observed{
				Err: natsjs.ErrStreamDrift,
			},
			want: drift,
		},
		{
			name: "a checkpoint bucket drift",
			args: &rolestack.Observed{
				Err: checkpoint.ErrBucketDrift,
			},
			want: drift,
		},
		{
			name: "a lease bucket drift",
			args: &rolestack.Observed{
				Err: lease.ErrBucketDrift,
			},
			want: drift,
		},
		{
			name: "a drift cancelled by a signal",
			args: &rolestack.Observed{
				Err:    fmt.Errorf("%w: %w", natsjs.ErrStreamDrift, context.Canceled),
				Signal: context.Canceled,
			},
		},
		{
			name: "a payload limit",
			args: &rolestack.Observed{
				Err: natsjs.ErrPayloadLimit,
			},
			want: verdict{
				Found: true,
				Code:  rolestack.ExitConfig,
				Level: slog.LevelError,
				Event: eventPayloadLimit,
				Hint:  hintMaxPayload,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := verdictOf(rolestack.RuleOutcome(natsexit.Rules(rolestacktest.InboxPrefixVariable), tt.args))

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s", diff)
			}
		})
	}
}

func TestADriftLogsItsStageAndOnlyItsDiff(t *testing.T) {
	failure := &natsjs.DriftError{
		Drifts: []natsjs.Drift{
			{
				Stream: "journal",
				Field:  "storage",
				Want:   "file",
				Got:    "memory",
			},
		},
	}
	logs := &logtest.Buffer{}
	rendering := &natsexit.Rendering{
		Stage:          stage,
		InboxPrefixEnv: rolestacktest.InboxPrefixVariable,
		Logger:         logtest.Logger(logs),
	}

	if _, refusal := natsexit.Render(t.Context(), fmt.Errorf("verify: %w", failure), rendering); refusal != nil {
		t.Fatalf("drift refused instead of logged: %v", refusal)
	}

	record := logs.Event(t, eventTopologyDrift)
	got := []string{
		fmt.Sprint(record["stage"]),
		fmt.Sprint(record["diff"]),
	}
	want := []string{
		stage,
		"journal stream configuration drifted: journal storage: want file, nats has memory",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("stage and diff attrs (-want +got):\n%s", diff)
	}
}

type unresolvedRender struct {
	Code       rolestack.ExitCode
	Refusal    string
	Unresolved string
}

func TestAnUnansweredProbeLogsTheSubjectsItCouldNotResolve(t *testing.T) {
	failure := &natsjs.WriteProbeError{
		Link:       "feed",
		Unresolved: []string{unresolvedSubject},
		Err:        context.DeadlineExceeded,
	}
	logs := &logtest.Buffer{}
	rendering := &natsexit.Rendering{
		Stage:          stage,
		InboxPrefixEnv: rolestacktest.InboxPrefixVariable,
		Logger:         logtest.Logger(logs),
	}

	code, refusal := natsexit.Render(t.Context(), fmt.Errorf("probe: %w", failure), rendering)

	record := logs.Event(t, rolestacktest.EventWriteProbeUnresolved)
	got := unresolvedRender{
		Code:       code,
		Refusal:    difftest.ErrText(refusal),
		Unresolved: fmt.Sprint(record["unresolved"]),
	}
	want := unresolvedRender{
		Code:       rolestack.ExitFailure,
		Unresolved: "[" + unresolvedSubject + "]",
	}
	difftest.Assert(t, "unanswered probe", want, got)
}

type renderedLines struct {
	Code  rolestack.ExitCode
	Lines []map[string]any
}

func TestAnInboxPrefixOutsideTheRightsExitsAsAConfigErrorNamingWhere(t *testing.T) {
	hintInboxPrefixDenied := "INBOX_VARIABLE is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	tests := []struct {
		name string
		args error
		want renderedLines
	}{
		{
			name: "the write probe of a link",
			args: &natsjs.WriteProbeError{
				Link:   "feed",
				Prefix: "_INBOX.ingester",
				Err:    natsjs.ErrInboxPrefixDenied,
			},
			want: renderedLines{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level":  logtest.LevelError,
						"msg":    "nats.inbox_prefix_denied",
						"stage":  stage,
						"link":   "feed",
						"prefix": "_INBOX.ingester",
						"hint":   hintInboxPrefixDenied,
					},
				},
			},
		},
		{
			name: "the auth proof",
			args: &natsjs.AuthError{
				At:  "publish",
				Err: natsjs.ErrInboxPrefixDenied,
			},
			want: renderedLines{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"msg":   "nats.inbox_prefix_denied",
						"stage": stage,
						"at":    "publish",
						"hint":  hintInboxPrefixDenied,
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			rendering := &natsexit.Rendering{
				Stage:          stage,
				InboxPrefixEnv: rolestacktest.InboxPrefixVariable,
				Logger:         logtest.Logger(logs),
			}

			code, refusal := natsexit.Render(t.Context(), tt.args, rendering)

			if refusal != nil {
				t.Fatalf("refused instead of logged: %v", refusal)
			}
			got := renderedLines{
				Code:  code,
				Lines: logtest.Picked(logs.Records(t), "level", "msg", "stage", "link", "prefix", "at", "hint"),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("rendered (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEachAuthProofVerdictNamesItsReasonHintAndStep(t *testing.T) {
	refused := func(reason, hint string) renderedLines {
		return renderedLines{
			Code: rolestack.ExitConfig,
			Lines: []map[string]any{
				{
					"level":  logtest.LevelError,
					"msg":    eventAuthNotRequired,
					"at":     "publish",
					"reason": reason,
					"hint":   hint,
				},
			},
		}
	}
	tests := []struct {
		name string
		args error
		want renderedLines
	}{
		{
			name: "anonymous admitted",
			args: natsjs.ErrAnonymousAdmitted,
			want: refused("anonymous_admitted", "give every NATS client an identity and no no_auth_user: hack/natsaccounts"),
		},
		{
			name: "plaintext allowed",
			args: natsjs.ErrPlaintextAllowed,
			want: refused("plaintext_allowed", "remove allow_non_tls"),
		},
		{
			name: "identity not mapped",
			args: natsjs.ErrIdentityNotMapped,
			want: refused("identity_not_mapped",
				"set verify_and_map and name the NATS user exactly as one of the certificate names"),
		},
		{
			name: "system account missing",
			args: natsjs.ErrNoSystemAccount,
			want: refused("system_account_missing", hintSystemAccountMissing),
		},
		{
			name: "inbox prefix denied",
			args: natsjs.ErrInboxPrefixDenied,
			want: renderedLines{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"msg":   "nats.inbox_prefix_denied",
						"at":    "publish",
						"hint": "INBOX_VARIABLE is outside the sub.allow of the creds or under their sub.deny; " +
							"take the value from the generator output",
					},
				},
			},
		},
		{
			name: "unresolved",
			args: context.DeadlineExceeded,
			want: renderedLines{
				Code: rolestack.ExitFailure,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"msg":   eventAuthProbeUnresolved,
						"hint":  hintAuthProbeUnresolved,
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			rendering := &natsexit.Rendering{
				Stage:          stage,
				InboxPrefixEnv: rolestacktest.InboxPrefixVariable,
				Logger:         logtest.Logger(logs),
			}
			failure := &natsjs.AuthError{
				At:  "publish",
				Err: tt.args,
			}

			code, refusal := natsexit.Render(t.Context(), failure, rendering)

			if refusal != nil {
				t.Fatalf("refused instead of logged: %v", refusal)
			}
			got := renderedLines{
				Code:  code,
				Lines: logtest.Picked(logs.Records(t), "level", "msg", "at", "reason", "hint"),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("rendered (-want +got):\n%s", diff)
			}
		})
	}
}
