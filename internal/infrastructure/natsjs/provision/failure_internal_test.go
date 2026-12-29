package provision

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	topologyDriftEvent  = "nats.topology_drift"
	timedOutEvent       = "provision.timed_out"
	authUnresolvedEvent = "nats.auth_probe_unresolved"
	natsURLScheme       = "nats://"
	streamCreateDenied  = "these creds cannot create streams — use the provisioner creds"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type verdict struct {
	Code    rolestack.ExitCode
	Event   string
	Refusal string
}

func TestProvisionExitsTwoOnADriftAndReportsATimeoutOnlyForACallItsBudgetCut(t *testing.T) {
	type args struct {
		err   error
		spent bool
	}
	tests := []struct {
		name string
		args args
		want verdict
	}{
		{
			name: "a drift found as the budget ran out",
			args: args{
				err:   fmt.Errorf("verify: %w", natsjs.ErrStreamDrift),
				spent: true,
			},
			want: verdict{
				Code:  rolestack.ExitConfig,
				Event: topologyDriftEvent,
			},
		},
		{
			name: "a drift next to a call the spent budget cut",
			args: args{
				err:   errors.Join(natsjs.ErrStreamDrift, context.DeadlineExceeded),
				spent: true,
			},
			want: verdict{
				Code:  rolestack.ExitConfig,
				Event: topologyDriftEvent,
			},
		},
		{
			name: "a call the spent budget cut",
			args: args{
				err:   fmt.Errorf("ensure: %w", context.DeadlineExceeded),
				spent: true,
			},
			want: verdict{
				Code:  rolestack.ExitFailure,
				Event: timedOutEvent,
			},
		},
		{
			name: "an auth proof the spent budget cut stays an unresolved proof",
			args: args{
				err: &natsjs.AuthError{
					At:  "publish",
					Err: context.DeadlineExceeded,
				},
				spent: true,
			},
			want: verdict{
				Code:  rolestack.ExitFailure,
				Event: authUnresolvedEvent,
			},
		},
		{
			name: "a call cut by its own timeout",
			args: args{
				err: fmt.Errorf("probe: %w", context.DeadlineExceeded),
			},
			want: verdict{
				Code:    rolestack.ExitFailure,
				Refusal: "probe: context deadline exceeded",
			},
		},
		{
			name: "a refused call as the budget ran out",
			args: args{
				err:   errors.New("refused"),
				spent: true,
			},
			want: verdict{
				Code:    rolestack.ExitFailure,
				Refusal: "refused",
			},
		},
		{
			name: "no room as the budget ran out",
			args: args{
				err:   fmt.Errorf("ensure stream DLQ: %w: not asked again: %w", fullServer(), context.DeadlineExceeded),
				spent: true,
			},
			want: verdict{
				Code: rolestack.ExitConfig,
				Refusal: "provision ran out of its budget: ensure stream DLQ: " + refusedByOne +
					": not asked again: context deadline exceeded" + needOfOne,
			},
		},
		{
			name: "a probe on a closed connection",
			args: args{
				err: fmt.Errorf("probe stream creation: %w", nats.ErrConnectionClosed),
			},
			want: verdict{
				Code:    rolestack.ExitFailure,
				Refusal: "probe stream creation: nats: connection closed",
			},
		},
		{
			name: "creds that cannot create streams",
			args: args{
				err: natsjs.ErrStreamCreateDenied,
			},
			want: verdict{
				Code:    rolestack.ExitConfig,
				Refusal: streamCreateDenied,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := budgetCtx(t, tt.args.spent)
			logs := &logtest.Buffer{}

			config := fullConfig(t, rights.ProvisionerName, natsURLScheme+porttest.Refused, logtest.Logger(logs), onePartition)

			code, refusal := failure(ctx, config, timedOut(ctx, tt.args.err))

			got := verdict{
				Code:    code,
				Event:   errorEvent(t, logs),
				Refusal: difftest.ErrText(refusal),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s\n%s", diff, logs.String())
			}
		})
	}
}

func fullServer() error {
	return &jetstream.APIError{
		Code:        serverError,
		ErrorCode:   storageResources,
		Description: "insufficient storage resources available",
	}
}

func budgetCtx(t *testing.T, spent bool) context.Context {
	t.Helper()
	if !spent {
		return t.Context()
	}
	ctx, cancel := context.WithTimeoutCause(t.Context(), 0, errTimedOut)
	t.Cleanup(cancel)
	<-ctx.Done()
	return ctx
}

func errorEvent(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	for _, record := range logs.Records(t) {
		if record["level"] == slog.LevelError.String() {
			return fmt.Sprint(record["msg"])
		}
	}
	return ""
}
