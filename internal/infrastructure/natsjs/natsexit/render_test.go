package natsexit_test

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	renderPrefix    = "faultline tokens: "
	renderHintBreak = "\n"
	fallbackHint    = "check faultline tokens list"
	ownedHint       = "use the provisioner creds"
	ownedEvent      = "provision.timed_out"
)

var (
	errUnlisted  = errors.New("store unavailable")
	errOwned     = errors.New("cannot create streams")
	errOwnedLog  = errors.New("budget spent")
	errAuthOwned = &natsjs.AuthError{
		At:  "publish",
		Err: errOwned,
	}
	errAuthOwnedLog = &natsjs.AuthError{
		At:  "publish",
		Err: errOwnedLog,
	}
)

type rendered struct {
	Code    rolestack.ExitCode
	Refusal string
	Event   string
}

type renderArgs struct {
	err      error
	fallback string
	logged   bool
}

func TestEveryOutcomeRendersAsOneLogEventOrOneRefusal(t *testing.T) {
	tests := []struct {
		name string
		args renderArgs
		want rendered
	}{
		{
			name: "an error no rule lists, without a hint",
			args: renderArgs{
				err: errUnlisted,
			},
			want: rendered{
				Code:    rolestack.ExitFailure,
				Refusal: renderPrefix + "store unavailable",
			},
		},
		{
			name: "an error no rule lists, with the caller's fallback hint",
			args: renderArgs{
				err:      errUnlisted,
				fallback: fallbackHint,
			},
			want: rendered{
				Code:    rolestack.ExitFailure,
				Refusal: renderPrefix + "store unavailable" + renderHintBreak + fallbackHint,
			},
		},
		{
			name: "a shared rule's hint beats the fallback when nothing logs",
			args: renderArgs{
				err:      natsjs.ErrPayloadLimit,
				fallback: fallbackHint,
			},
			want: rendered{
				Code:    rolestack.ExitConfig,
				Refusal: renderPrefix + natsjs.ErrPayloadLimit.Error() + renderHintBreak + hintMaxPayload,
			},
		},
		{
			name: "a shared rule's event is logged, not refused, when a logger is given",
			args: renderArgs{
				err:    natsjs.ErrPayloadLimit,
				logged: true,
			},
			want: rendered{
				Code:  rolestack.ExitConfig,
				Event: eventPayloadLimit,
			},
		},
		{
			name: "a caller's own rule without an event refuses with its hint",
			args: renderArgs{
				err:    errOwned,
				logged: true,
			},
			want: rendered{
				Code:    rolestack.ExitConfig,
				Refusal: renderPrefix + "cannot create streams" + renderHintBreak + ownedHint,
			},
		},
		{
			name: "a caller's own rule with an event is logged",
			args: renderArgs{
				err:    errOwnedLog,
				logged: true,
			},
			want: rendered{
				Code:  rolestack.ExitFailure,
				Event: ownedEvent,
			},
		},
		{
			name: "a shared rule beats the caller's own rule that matches the same error when nothing logs",
			args: renderArgs{
				err: errAuthOwned,
			},
			want: rendered{
				Code:    rolestack.ExitFailure,
				Refusal: renderPrefix + errAuthOwned.Error() + renderHintBreak + hintAuthProbeUnresolved,
			},
		},
		{
			name: "a shared rule's event beats the caller's own event for the same error",
			args: renderArgs{
				err:    errAuthOwnedLog,
				logged: true,
			},
			want: rendered{
				Code:  rolestack.ExitFailure,
				Event: eventAuthProbeUnresolved,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			rendering := &natsexit.Rendering{
				Stage:        stage,
				Rules:        ownedRules(),
				Prefix:       renderPrefix,
				HintBreak:    renderHintBreak,
				FallbackHint: tt.args.fallback,
			}
			if tt.args.logged {
				rendering.Logger = logtest.Logger(logs)
			}

			code, refusal := natsexit.Render(t.Context(), tt.args.err, rendering)

			got := rendered{
				Code:    code,
				Refusal: refusalText(refusal, tt.args.err),
				Event:   loggedEvent(t, logs),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("rendered (-want +got):\n%s", diff)
			}
		})
	}
}

func ownedRules() []rolestack.Rule {
	return []rolestack.Rule{
		{
			Applies: func(seen *rolestack.Observed) bool {
				return errors.Is(seen.Err, errOwned)
			},
			Outcome: func(*rolestack.Observed) rolestack.Outcome {
				return rolestack.Outcome{
					Code: rolestack.ExitConfig,
					Hint: ownedHint,
				}
			},
		},
		{
			Applies: func(seen *rolestack.Observed) bool {
				return errors.Is(seen.Err, errOwnedLog)
			},
			Outcome: func(*rolestack.Observed) rolestack.Outcome {
				return rolestack.Outcome{
					Code:  rolestack.ExitFailure,
					Level: slog.LevelError,
					Event: ownedEvent,
				}
			},
		},
	}
}

func refusalText(refusal, cause error) string {
	if refusal != nil && !errors.Is(refusal, cause) {
		return "refusal lost its cause: " + refusal.Error()
	}
	return difftest.ErrText(refusal)
}

func loggedEvent(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	records := logs.Records(t)
	if len(records) == 0 {
		return ""
	}
	return fmt.Sprint(records[0]["msg"])
}
