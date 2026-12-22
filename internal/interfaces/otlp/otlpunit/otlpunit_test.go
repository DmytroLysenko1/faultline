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
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const maxGrants = 1024

var (
	errServe           = errors.New("serve failed on stop")
	errNoAuthenticator = errors.New("no authenticator")
)

func unservedAddress() netaddr.ListenAddress {
	return netaddr.ListenAddress{
		Host: "127.0.0.1",
		Port: "4317",
	}
}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func layerOf(tb testing.TB, config *Config, auth AuthSource) rolestack.Layer {
	tb.Helper()
	current, err := Layer(config, auth)
	if err != nil {
		tb.Fatalf("Layer: %v", err)
	}
	return current
}

func stuckLayer(tb testing.TB, logs *logtest.Buffer, server grpcServer) rolestack.Layer {
	current := layerOf(tb, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		MaxGrants:         maxGrants,
		Logger:            logtest.Logger(logs),
	}, nil)
	unit := current.Unit.(*receiver)
	unit.server = server
	current.Listening = nil
	current.Unit = rolestacktest.Serving{
		Unit: unit,
		Serve: func(sup rolestack.Supervisor) {
			unit.sup = sup
			sup.Spawn(Component, func() error {
				return rolestack.WithoutSentinel(server.Serve(nil), grpc.ErrServerStopped)
			})
		},
	}
	return current
}

func TestAHangingGracefulStopFallsBackToStopWithAForcedStopWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := httpstoptest.NewServer(&logtest.EventLog{}, Component, grpc.ErrServerStopped)
		server.HangGraceful = true
		role := &rolestack.Stack{
			Layers: []rolestack.Layer{stuckLayer(t, logs, server)},
		}

		code := rolestacktest.SignalServed(t, role, logs)
		server.Release()

		rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
		difftest.Assert(t, "forced stop lines", []map[string]any{
			{
				"level": logtest.LevelWarn,
				"layer": layerName,
			},
		}, logtest.Picked(logs.All(t, rolestack.EventForcedStop), "level", "layer"))
	})
}

func TestTheOTLPLayerReturnsItsServersStopError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := httpstoptest.NewServer(&logtest.EventLog{}, Component, errServe)
		running := rolestacktest.Run(t, logs, stuckLayer(t, logs, server))

		rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)

		failed := logs.Event(t, rolestack.EventLayerStopFailed)
		if !strings.Contains(failed["error"].(string), errServe.Error()) {
			t.Errorf("stop failure %v, want the server's own error", failed)
		}
	})
}

func TestAStopBeforeServingStopsNothing(t *testing.T) {
	logs := &logtest.Buffer{}
	current := layerOf(t, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		Logger:            logtest.Logger(logs),
	}, nil)
	if err := current.Unit.Stop(t.Context()); err != nil {
		t.Fatalf("stop = %v, want nil", err)
	}
	difftest.Assert(t, "stats before serving", []slog.Attr(nil), current.StatsGroups(t.Context()))
}

func TestTheLayerBudgetCoversTheDrainGraceAndTheCloseWait(t *testing.T) {
	current := layerOf(t, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		Logger:            logtest.Logger(&logtest.Buffer{}),
	}, nil)
	difftest.Assert(t, "stop budget", 3500*time.Millisecond+httpstop.CloseWait, current.StopBudget)
}

func TestTheDrainGraceIsTheHandshakeTimeoutAndHalfASecond(t *testing.T) {
	difftest.Assert(t, "drain grace", 3500*time.Millisecond, drainGrace)
}

func TestTheAdmissionTokensReserveTwoEntriesPerGrant(t *testing.T) {
	current := layerOf(t, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		MaxGrants:         maxGrants,
		Logger:            logtest.Logger(&logtest.Buffer{}),
	}, nil)
	got := map[string]int64{}
	for _, part := range current.Contributions() {
		got[part.Name] = part.Bytes
	}
	difftest.Assert(t, "admission tokens", int64(2*admission.EntryHeapBytes*maxGrants), got["admission tokens"])
}

func TestTheLayerKeepsTheConfigItWasBuiltWith(t *testing.T) {
	config := &Config{
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		Address:           unservedAddress(),
		Logger:            logtest.Logger(&logtest.Buffer{}),
	}
	current := layerOf(t, config, nil)
	config.Address.Port = "4318"
	difftest.Assert(t, "address", unservedAddress(), current.Unit.(*receiver).config.Address)
}

type failingSource struct{}

func (failingSource) Authenticator() (*ingestauth.Authenticator, error) {
	return nil, errNoAuthenticator
}

func (failingSource) TokensGroup(context.Context) slog.Attr {
	return slog.Attr{}
}

func TestAnAuthenticatorTheSourceCannotGiveFailsTheTapStage(t *testing.T) {
	current := layerOf(t, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		Clock:             clocktest.NewManual(time.Unix(0, 0)),
		Logger:            logtest.Logger(&logtest.Buffer{}),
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
