package otlpunit

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop/httpstoptest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	maxGrants         = 1024
	memoryBufferBytes = 64 << 10
)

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

type servedIngest interface {
	ingestStopper
	Serve(listener net.Listener) error
}

func stuckLayer(tb testing.TB, logs *logtest.Buffer, server servedIngest) rolestack.Layer {
	current := layerOf(tb, &Config{
		Address:           unservedAddress(),
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		MaxGrants:         maxGrants,
		Logger:            logtest.Logger(logs),
	}, nil)
	unit := current.Unit.(*receiver)
	unit.ingest = server
	current.Listening = nil
	served := make(chan struct{})
	current.Unit = rolestacktest.Serving{
		Unit: unit,
		Serve: func(sup rolestack.Supervisor) {
			unit.sup = sup
			sup.Spawn(Component, func() error {
				defer close(served)
				return rolestack.WithoutSentinel(server.Serve(nil), grpc.ErrServerStopped)
			})
			sup.Spawn(componentFatal, func() error {
				<-served
				return nil
			})
		},
	}
	return current
}

func TestAHangingGracefulStopFallsBackToStopWithAForcedStopWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := httpstoptest.NewServer(&logtest.EventLog{}, Component, grpc.ErrServerStopped)
		server.HangShutdown = true
		role := &rolestack.Stack{
			Layers: []rolestack.Layer{stuckLayer(t, logs, server)},
		}

		code := rolestacktest.SignalServed(t, role, logs)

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

type blockingJournal struct {
	release chan struct{}
	outcome func() error
}

func (j *blockingJournal) Append(context.Context, []span.Span) error {
	<-j.release
	return j.outcome()
}

type exportingStack struct {
	journal  *blockingJournal
	logs     *logtest.Buffer
	notify   *signaltest.Notify
	exported chan error
	code     <-chan rolestack.ExitCode
}

func holdOneExport(t *testing.T, outcome func() error) *exportingStack {
	t.Helper()
	held := &exportingStack{
		journal: &blockingJournal{
			release: make(chan struct{}),
			outcome: outcome,
		},
		logs:     &logtest.Buffer{},
		notify:   signaltest.NewNotify(),
		exported: make(chan error, 1),
	}
	listener := otlptest.ListenInMemory(memoryBufferBytes)
	held.code = rolestacktest.Launch(t, &rolestack.Stack{
		Layers: []rolestack.Layer{held.layerOn(t, listener)},
	}, held.notify.Context, held.logs)
	client := ptraceotlp.NewGRPCClient(otlptest.Dial(t, "bufconn", grpc.WithContextDialer(
		func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		},
	)))
	go func() {
		_, err := client.Export(t.Context(), oneSpanRequest())
		held.exported <- err
	}()
	synctest.Wait()
	return held
}

func (e *exportingStack) layerOn(t *testing.T, listener net.Listener) rolestack.Layer {
	t.Helper()
	config := servingConfig(unservedAddress(), maxConnections, e.logs)
	config.Journal = func() ingest.SpanJournal {
		return e.journal
	}
	current := layerOf(t, config, tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
	current.Unit.(*receiver).openListener = func(context.Context, string, string) (net.Listener, error) {
		return listener, nil
	}
	return current
}

func (e *exportingStack) failedStop(t *testing.T) map[string]any {
	t.Helper()
	failed := e.logs.All(t, rolestack.EventStopFailed)
	difftest.Assert(t, "stop failures", []map[string]any{
		{
			"level":  logtest.LevelError,
			"layers": []any{layerName},
		},
	}, logtest.Picked(failed, "level", "layers"))
	return failed[0]
}

func panicking() error {
	panic("the journal broke")
}

func TestAnExecutePanicFailsTheOTLPStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExport(t, panicking)
		held.notify.Send()
		synctest.Wait()

		close(held.journal.release)

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		if err := <-held.exported; err == nil {
			t.Error("the export whose journal panicked was accepted")
		}
		logtest.AssertNoLine(t, held.logs, rolestack.EventComponentExit)
		difftest.Assert(t, "stop error", layerName+": "+otlp.ErrExecutePanicked.Error(), held.failedStop(t)["error"])
	})
}

func TestAnExecutePanicWhileServingEndsTheRole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExport(t, panicking)

		close(held.journal.release)

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		if err := <-held.exported; err == nil {
			t.Error("the export whose journal panicked was accepted")
		}
		difftest.Assert(t, "component exits", []map[string]any{
			{
				"level":     logtest.LevelError,
				"component": componentFatal,
			},
		}, logtest.Picked(held.logs.All(t, rolestack.EventComponentExit), "level", "component"))
	})
}

func TestAHandlerIgnoringItsContextFailsTheOTLPStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExport(t, func() error {
			return nil
		})
		held.notify.Send()

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		close(held.journal.release)

		if err := <-held.exported; err == nil {
			t.Error("the export of an abandoned stop was accepted")
		}
		difftest.Assert(t, "failed layers", []map[string]any{
			{
				"level": logtest.LevelWarn,
				"layer": layerName,
			},
		}, logtest.Picked(held.logs.All(t, rolestack.EventLayerStopFailed), "level", "layer"))
		failed := held.failedStop(t)["error"].(string)
		difftest.Assert(t, "abandoned step, outliving watch, hard stop", []bool{true, true, false}, []bool{
			strings.Contains(failed, ctxtime.ErrStepAbandoned.Error()),
			strings.Contains(failed, componentFatal+": "),
			strings.Contains(held.logs.String(), httpstop.ErrHardStillRunning.Error()),
		})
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
