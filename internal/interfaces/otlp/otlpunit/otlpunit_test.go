package otlpunit

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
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
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	maxGrants         = 1024
	memoryBufferBytes = 64 << 10
)

var (
	errServe           = errors.New("serve failed on stop")
	errNoAuthenticator = errors.New("no authenticator")
	errCloseGRPC       = errors.New("the grpc port does not close")
	errCloseHTTP       = errors.New("the http port does not close")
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

func layerOf(tb testing.TB, config *Config, auth authSource) rolestack.Layer {
	tb.Helper()
	current, err := Layer(config, auth)
	if err != nil {
		tb.Fatalf("Layer: %v", err)
	}
	return current
}

type failingClose struct {
	net.Listener

	err error
}

func (f failingClose) Close() error {
	return errors.Join(f.Listener.Close(), f.err)
}

func TestAnIngestThatCannotBeBuiltClosesItsListeners(t *testing.T) {
	tests := []struct {
		name    string
		args    func(config *Config) *Config
		want    listenCounts
		wantErr []error
	}{
		{
			name: "the grpc port alone",
			args: func(config *Config) *Config {
				return config
			},
			want: listenCounts{
				Started: 1,
				Open:    []string{},
			},
			wantErr: []error{errCloseGRPC},
		},
		{
			name: "both ports",
			args: withHTTP,
			want: listenCounts{
				Started: 2,
				Open:    []string{},
			},
			wantErr: []error{errCloseGRPC, errCloseHTTP},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listens := &porttest.Listens{}
			hooked := &clocktest.Hooked{
				Manual: clocktest.NewManual(time.Unix(0, 0)),
			}
			config := tt.args(servingConfig(porttest.LoopbackAddress(), maxConnections, &logtest.Buffer{}))
			config.Clock = hooked
			unit := layerOf(t, config, otlptest.AdmittingSource(t)).Unit.(*receiver)
			unit.openListener = func(ctx context.Context, network, address string) (net.Listener, error) {
				opened, err := listens.Listen(ctx, network, address)
				return failingClose{
					Listener: opened,
					err:      tt.wantErr[listens.Count()-1],
				}, err
			}
			hooked.AfterRead = func() {
				if listens.Count() == tt.want.Started {
					unit.config.Logger = nil
				}
			}

			err := unit.Start(t.Context(), rolestacktest.Idle())

			failed, staged := errors.AsType[*rolestack.StageError](err)
			if !staged || failed.Stage != "otlp/ingest" || !strings.Contains(err.Error(), "clock or logger missing") {
				t.Errorf("Start = %v, want the stage otlp/ingest to miss its logger", err)
			}
			for _, want := range tt.wantErr {
				if !errors.Is(err, want) {
					t.Errorf("Start = %v, want it to report %v", err, want)
				}
			}
			difftest.Assert(t, "listens", tt.want, listenCounts{
				Started: listens.Count(),
				Open:    listens.Open(),
			})
			if err := unit.Stop(t.Context()); err != nil {
				t.Errorf("Stop after the refused start: %v", err)
			}
		})
	}
}

type servedIngest interface {
	Shutdown(ctx context.Context) error
	Close() error
	Serve(listener net.Listener) error
}

type uncountedIngest struct {
	servedIngest
}

func (uncountedIngest) Stats() otlp.IngestStats {
	return otlp.IngestStats{}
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
	unit.published.Store(&published{
		received: uncountedIngest{
			servedIngest: server,
		},
	})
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
	outcome func(ctx context.Context) error
}

func (j *blockingJournal) Append(ctx context.Context, _ []span.Span) error {
	<-j.release
	return j.outcome(ctx)
}

type exportingStack struct {
	journal  *blockingJournal
	logs     *logtest.Buffer
	notify   *signaltest.Notify
	exported chan error
	answered chan int
	code     <-chan rolestack.ExitCode
}

func holdOneExportPerPort(t *testing.T, outcome func(ctx context.Context) error) *exportingStack {
	t.Helper()
	held := &exportingStack{
		journal: &blockingJournal{
			release: make(chan struct{}),
			outcome: outcome,
		},
		logs:     &logtest.Buffer{},
		notify:   signaltest.NewNotify(),
		exported: make(chan error, 1),
		answered: make(chan int, 1),
	}
	config := withHTTP(servingConfig(unservedAddress(), maxConnections, held.logs))
	listeners := map[string]*otlptest.MemoryListener{
		config.Address.String():     otlptest.ListenInMemory(memoryBufferBytes),
		config.HTTPAddress.String(): otlptest.ListenInMemory(memoryBufferBytes),
	}
	held.code = rolestacktest.Launch(t, &rolestack.Stack{
		Layers: []rolestack.Layer{held.layerOn(t, config, listeners)},
	}, held.notify.Context, held.logs)
	held.exportOver(t, listeners[config.Address.String()])
	held.postOver(t, listeners[config.HTTPAddress.String()])
	synctest.Wait()
	return held
}

func (e *exportingStack) layerOn(
	t *testing.T,
	config *Config,
	listeners map[string]*otlptest.MemoryListener,
) rolestack.Layer {
	t.Helper()
	config.Journal = func() ingest.SpanJournal {
		return e.journal
	}
	current := layerOf(t, config, tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
	current.Unit.(*receiver).openListener = func(_ context.Context, _, address string) (net.Listener, error) {
		return listeners[address], nil
	}
	return current
}

func (e *exportingStack) exportOver(t *testing.T, listener *otlptest.MemoryListener) {
	t.Helper()
	client := ptraceotlp.NewGRPCClient(otlptest.Dial(t, "bufconn", grpc.WithContextDialer(
		func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		},
	)))
	go func() {
		_, err := client.Export(t.Context(), oneSpanRequest())
		e.exported <- err
	}()
}

func (e *exportingStack) postOver(t *testing.T, listener *otlptest.MemoryListener) {
	t.Helper()
	client := clientOver(t, &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		},
	})
	go func() {
		status, err := postOneSpan(t.Context(), client, "http://bufconn"+otlptest.TracesPath)
		if err != nil {
			status = 0
		}
		e.answered <- status
	}()
}

func (e *exportingStack) assertNothingAccepted(t *testing.T) {
	t.Helper()
	if err := <-e.exported; err == nil {
		t.Error("the grpc export was accepted")
	}
	difftest.Assert(t, "http status of a post without an answer", 0, <-e.answered)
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

func panicking(context.Context) error {
	panic("the journal broke")
}

func TestStopDrainsTheOTLPLayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExportPerPort(t, context.Context.Err)
		held.notify.Send()
		synctest.Wait()

		close(held.journal.release)

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitOK, held.logs)
		if err := <-held.exported; err != nil {
			t.Errorf("the grpc export in flight at the stop: %v", err)
		}
		difftest.Assert(t, "http status of the post in flight at the stop", http.StatusOK, <-held.answered)
	})
}

func TestAnExecutePanicFailsTheOTLPStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExportPerPort(t, panicking)
		held.notify.Send()
		synctest.Wait()

		close(held.journal.release)

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		held.assertNothingAccepted(t)
		logtest.AssertNoLine(t, held.logs, rolestack.EventComponentExit)
		difftest.Assert(t, "stop error", layerName+": "+otlp.ErrExecutePanicked.Error(), held.failedStop(t)["error"])
	})
}

func TestAnExecutePanicWhileServingEndsTheRole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := holdOneExportPerPort(t, panicking)

		close(held.journal.release)

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		held.assertNothingAccepted(t)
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
		held := holdOneExportPerPort(t, func(context.Context) error {
			return nil
		})
		held.notify.Send()

		rolestacktest.AssertCode(t, <-held.code, rolestack.ExitFailure, held.logs)
		close(held.journal.release)

		held.assertNothingAccepted(t)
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
