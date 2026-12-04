package otlpunit

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop/httpstoptest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const maxGrants = 1024

var (
	errServe           = errors.New("serve failed on stop")
	errNoAuthenticator = errors.New("no authenticator")
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type servingFake struct {
	*receiver
}

func (s servingFake) Start(_ context.Context, sup rolestack.Supervisor) error {
	s.sup = sup
	sup.Spawn(component, func() error {
		return rolestack.WithoutSentinel(s.server.Serve(nil), grpc.ErrServerStopped)
	})
	return nil
}

func stuckLayer(logs *logtest.Buffer, server grpcServer) rolestack.Layer {
	current := Layer(&Config{
		MaxGrants: maxGrants,
		Logger:    logtest.Logger(logs),
	}, nil)
	unit := current.Unit.(*receiver)
	unit.server = server
	current.Unit = servingFake{
		receiver: unit,
	}
	return current
}

type stuckStop struct {
	Code      rolestack.ExitCode
	Forced    []any
	Abandoned bool
}

func TestAForcedOTLPStopIsAWarningOnlyWhenItsGoroutineExits(t *testing.T) {
	tests := []struct {
		name string
		args bool
		want stuckStop
	}{
		{
			name: "Stop ends the goroutine: one forced stop, code 0",
			want: stuckStop{
				Code:   rolestack.ExitOK,
				Forced: []any{layerName},
			},
		},
		{
			name: "the goroutine outlives Stop: no forced stop, the step is abandoned, code 1",
			args: true,
			want: stuckStop{
				Code:      rolestack.ExitFailure,
				Forced:    []any{},
				Abandoned: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				server := httpstoptest.NewServer(&logtest.EventLog{}, component, grpc.ErrServerStopped)
				server.HangGraceful = true
				server.IgnoreStop = tt.args
				role := &rolestack.Stack{
					Layers: []rolestack.Layer{stuckLayer(logs, server)},
				}

				code := rolestacktest.SignalServed(t, role, logs)
				server.Release()

				rolestacktest.AssertCode(t, code, tt.want.Code, logs)
				failed := logs.Event(t, rolestack.EventLayerStopFailed)
				abandoned := failed != nil
				message, _ := failed["error"].(string)
				withCause := ctxtime.ErrStepAbandoned.Error() + ": " + context.DeadlineExceeded.Error()
				stillRunning := httpstop.ErrHardStillRunning.Error()
				onlyTheDeadline := strings.Contains(message, withCause) && !strings.Contains(message, stillRunning)
				if abandoned && !onlyTheDeadline {
					t.Errorf("layer_stop_failed error = %q, want the GracefulStop deadline as the only cause", message)
				}
				got := stuckStop{
					Forced:    logtest.Values(logs.All(t, rolestack.EventForcedStop), "layer"),
					Abandoned: abandoned,
				}
				want := tt.want
				want.Code = 0
				difftest.Assert(t, "forced stop and abandoned", want, got)
			})
		})
	}
}

func TestTheOTLPLayerReturnsItsServersStopError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := httpstoptest.NewServer(&logtest.EventLog{}, component, errServe)
		running := rolestacktest.Run(t, logs, stuckLayer(logs, server))

		rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)

		failed := logs.Event(t, rolestack.EventLayerStopFailed)
		if !strings.Contains(failed["error"].(string), errServe.Error()) {
			t.Errorf("stop failure %v, want the server's own error", failed)
		}
	})
}

func TestAStopBeforeServingStopsNothing(t *testing.T) {
	logs := &logtest.Buffer{}
	current := Layer(&Config{
		Logger: logtest.Logger(logs),
	}, nil)
	if err := current.Unit.Stop(t.Context()); err != nil {
		t.Fatalf("stop = %v, want nil", err)
	}
	difftest.Assert(t, "stats before serving", []slog.Attr(nil), current.StatsGroups(t.Context()))
}

func TestTheLayerBudgetCoversTheDrainGraceAndTheCloseWait(t *testing.T) {
	current := Layer(&Config{
		Logger: logtest.Logger(&logtest.Buffer{}),
	}, nil)
	difftest.Assert(t, "stop budget", 3500*time.Millisecond+httpstop.CloseWait, current.StopBudget)
}

func TestTheDrainGraceIsTheHandshakeTimeoutAndHalfASecond(t *testing.T) {
	difftest.Assert(t, "drain grace", 3500*time.Millisecond, drainGrace)
}

func TestTheAdmissionTokensReserveTwoEntriesPerGrant(t *testing.T) {
	current := Layer(&Config{
		MaxGrants: maxGrants,
		Logger:    logtest.Logger(&logtest.Buffer{}),
	}, nil)
	got := map[string]int64{}
	for _, part := range current.Contributions() {
		got[part.Name] = part.Bytes
	}
	difftest.Assert(t, "admission tokens", int64(2*admission.EntryHeapBytes*maxGrants), got["admission tokens"])
}

func TestTheLayerKeepsTheConfigItWasBuiltWith(t *testing.T) {
	config := &Config{
		Address: "127.0.0.1:4317",
		Logger:  logtest.Logger(&logtest.Buffer{}),
	}
	current := Layer(config, nil)
	config.Address = "127.0.0.1:4318"
	difftest.Assert(t, "address", "127.0.0.1:4317", current.Unit.(*receiver).config.Address)
}

type failingSource struct{}

func (failingSource) Authenticator() (*ingestauth.Authenticator, error) {
	return nil, errNoAuthenticator
}

func (failingSource) TokensGroup(context.Context) slog.Attr {
	return slog.Attr{}
}

func TestAnAuthenticatorTheSourceCannotGiveFailsTheTapStage(t *testing.T) {
	current := Layer(&Config{
		Clock:  clocktest.NewManual(time.Unix(0, 0)),
		Logger: logtest.Logger(&logtest.Buffer{}),
	}, failingSource{})

	err := current.Unit.Start(t.Context(), rolestacktest.Idle())

	stage, _ := errors.AsType[*rolestack.StageError](err)
	difftest.Assert(t, "the failed stage and its cause", []any{stageTap, true}, []any{
		stage.Stage,
		errors.Is(err, errNoAuthenticator),
	})
}

func TestTheServerAndTheTapShareTheUnitsClock(t *testing.T) {
	unitClock := clocktest.NewManual(time.Unix(0, 0))
	unit := &receiver{
		config: Config{
			Clock:  unitClock,
			Logger: logtest.Logger(&logtest.Buffer{}),
		},
	}

	difftest.Assert(t, "the unit's clock in the server and tap options", true, unit.options().Clock == unitClock)
}
