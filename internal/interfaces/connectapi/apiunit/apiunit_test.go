package apiunit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop/httpstoptest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	readyPath = "/readyz"
)

var (
	errServe  = errors.New("serve failed on stop")
	errRoutes = errors.New("routes failed")
	errClose  = errors.New("close failed")
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func brokenRoutes(trace.TracerProvider) (http.Handler, error) {
	return nil, errRoutes
}

func layerOn(address, probe netaddr.ListenAddress, routes Routes, logs *logtest.Buffer) rolestack.Layer {
	return Layer(&Config{
		Address:   address,
		OTLPProbe: probe,
		Tracer:    apiunittest.NoopTracer{},
		Logger:    logtest.Logger(logs),
	}, routes)
}

func countedLayer(
	listens *porttest.Listens,
	probe netaddr.ListenAddress,
	routes Routes,
	logs *logtest.Buffer,
) rolestack.Layer {
	current := layerOn(porttest.LoopbackAddress(), probe, routes, logs)
	current.Unit.(*unit).openListener = listens.Listen
	return current
}

func servingFake(logs *logtest.Buffer, server httpServer) rolestack.Layer {
	current := layerOn(netaddr.ListenAddress{}, netaddr.ListenAddress{}, apiunittest.HealthRoutes, logs)
	served := current.Unit.(*unit)
	current.Listening = nil
	current.Unit = rolestacktest.Serving{
		Unit: served,
		Serve: func(sup rolestack.Supervisor) {
			served.serve(sup, server, nil)
		},
	}
	return current
}

func newFakeAPI(events *logtest.EventLog) *httpstoptest.Server {
	return httpstoptest.NewServer(events, Component, http.ErrServerClosed)
}

func TestTheHTTPLayerServesUntilStoppedThenClosesItsListener(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	running := rolestacktest.Run(t, logs, countedLayer(listens, netaddr.ListenAddress{}, apiunittest.HealthRoutes, logs))
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	client := &http.Client{}
	if status := getStatus(t, client, address); status != http.StatusOK {
		t.Errorf("GET %s = %d, want %d", apiunittest.HealthPath, status, http.StatusOK)
	}
	client.CloseIdleConnections()
	difftest.Assert(t, "open while serving", []string{address}, listens.Open())

	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

	difftest.Assert(t, "open after the stop", []string{}, listens.Open())
}

func getStatus(t *testing.T, client *http.Client, address string) int {
	t.Helper()
	target := "http://" + address + apiunittest.HealthPath
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
	return response.StatusCode
}

func TestTheHTTPLayerReturnsItsServersStopError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := httpstoptest.NewServer(&logtest.EventLog{}, Component, errServe)
		running := rolestacktest.Run(t, logs, servingFake(logs, server))
		rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)
		assertStopFailure(t, logs, errServe)
	})
}

func assertStopFailure(t *testing.T, logs *logtest.Buffer, want error) {
	t.Helper()
	failed := logs.Event(t, rolestack.EventLayerStopFailed)
	if !strings.Contains(failed["error"].(string), want.Error()) {
		t.Errorf("stop failure %v, want %v", failed, want)
	}
}

func TestAFreeOTLPPortPassesTheProbe(t *testing.T) {
	logs := &logtest.Buffer{}
	probed := layerOn(porttest.LoopbackAddress(), porttest.LoopbackAddress(), apiunittest.HealthRoutes, logs)
	running := rolestacktest.Run(t, logs, probed)
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
}

type startFailure struct {
	Stage any
	Named bool
	Open  []string
	Count int
}

func failureOf(t *testing.T, layer rolestack.Layer, logs *logtest.Buffer, listens *porttest.Listens, cause string) startFailure {
	t.Helper()
	rolestacktest.AssertCode(t, rolestacktest.Run(t, logs, layer).Stop(), rolestack.ExitFailure, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
	logtest.AssertNoLine(t, logs, rolestack.EventListening)
	failed := logs.Event(t, rolestack.EventStartFailed)
	return startFailure{
		Stage: failed["stage"],
		Named: strings.Contains(failed["error"].(string), cause),
		Open:  listens.Open(),
		Count: listens.Count(),
	}
}

func TestABusyAPIPortFailsTheListenStage(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	busy := porttest.BusyAddress(t)
	layer := countedLayer(listens, netaddr.ListenAddress{}, apiunittest.HealthRoutes, logs)
	layer.Unit.(*unit).config.Address = busy

	got := failureOf(t, layer, logs, listens, "listen api "+busy.String()+": ")

	difftest.Assert(t, "start failure", startFailure{
		Stage: "http/listen",
		Named: true,
		Count: 1,
	}, got)
}

func TestAFailureAfterTheListenClosesTheListener(t *testing.T) {
	busy := porttest.BusyAddress(t)
	type args struct {
		probe  netaddr.ListenAddress
		routes Routes
		cause  string
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "a busy otlp port",
			args: args{
				probe:  busy,
				routes: apiunittest.HealthRoutes,
				cause:  "listen otlp " + busy.String() + ": ",
			},
			want: "http/probe_otlp",
		},
		{
			name: "broken routes",
			args: args{
				routes: brokenRoutes,
				cause:  "routes failed",
			},
			want: "http/routes",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs, listens := &logtest.Buffer{}, &porttest.Listens{}
			layer := countedLayer(listens, tt.args.probe, tt.args.routes, logs)

			got := failureOf(t, layer, logs, listens, tt.args.cause)

			difftest.Assert(t, "start failure", startFailure{
				Stage: tt.want,
				Named: true,
				Count: 1,
			}, got)
		})
	}
}

func TestAStuckShutdownFallsBackToClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, events := &logtest.Buffer{}, &logtest.EventLog{}
		server := newFakeAPI(events)
		server.HangShutdown = true
		running := rolestacktest.Run(t, logs, servingFake(logs, server))
		began := time.Now()
		code := running.Stop()
		elapsed := time.Since(began)
		rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
		difftest.Assert(t, "stop elapsed", shutdownGrace, elapsed)
		difftest.Assert(t, "server calls", []string{Component + ".shutdown", Component + ".close"}, events.List())
		difftest.Assert(t, "forced_stop lines", []map[string]any{{
			"level": logtest.LevelWarn,
			"layer": layerName,
		}},
			logtest.Picked(logs.All(t, rolestack.EventForcedStop), "level", "layer"))
	})
}

func TestAFailedCloseJoinsTheForcedStopLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		server := newFakeAPI(&logtest.EventLog{})
		server.HangShutdown = true
		server.CloseErr = errClose
		running := rolestacktest.Run(t, logs, servingFake(logs, server))
		rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
		want := []map[string]any{
			{
				"layer": layerName,
				"error": errors.Join(context.DeadlineExceeded, errClose).Error(),
			},
		}
		difftest.Assert(t, "forced_stop lines", want, logtest.Picked(logs.All(t, rolestack.EventForcedStop), "layer", "error"))
	})
}

func TestTheLayerBudgetCoversTheGraceAndTheCloseWait(t *testing.T) {
	current := layerOn(netaddr.ListenAddress{}, netaddr.ListenAddress{}, apiunittest.HealthRoutes, &logtest.Buffer{})
	difftest.Assert(t, "stop budget", shutdownGrace+httpstop.CloseWait, current.StopBudget)
}

func TestOnlyAResponseBudgetContributesToTheMemoryBudget(t *testing.T) {
	tests := []struct {
		name string
		args int64
		want []membudget.Contribution
	}{
		{
			name: "no response budget",
			want: nil,
		},
		{
			name: "a one-byte response budget",
			args: 1,
			want: []membudget.Contribution{
				{
					Name:  "api responses",
					Bytes: 1,
				},
			},
		},
		{
			name: "a response budget",
			args: 256 * size.MiB,
			want: []membudget.Contribution{
				{
					Name:  "api responses",
					Bytes: 256 * size.MiB,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			role := &rolestack.Stack{
				Layers: []rolestack.Layer{Layer(&Config{
					ResponseBudget: tt.args,
				}, apiunittest.HealthRoutes)},
			}
			difftest.Assert(t, "contributions", tt.want, role.Contributions())
		})
	}
}

func TestTheRoutesAnswerHealthAndReadinessNextToTheirOwn(t *testing.T) {
	ready := false
	own := func(trace.TracerProvider) (*http.ServeMux, error) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /own", func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusTeapot)
		})
		return mux, nil
	}
	handler, err := WithProbes(func() bool {
		return ready
	}, own)(apiunittest.NoopTracer{}.TracerProvider())
	if err != nil {
		t.Fatalf("routes: %v", err)
	}
	status := func(path string) int {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
		return recorder.Code
	}

	before := []int{status(apiunittest.HealthPath), status(readyPath), status("/own")}
	ready = true
	after := []int{status(apiunittest.HealthPath), status(readyPath), status("/own")}

	difftest.Assert(t, "while not ready", []int{http.StatusOK, http.StatusServiceUnavailable, http.StatusTeapot}, before)
	difftest.Assert(t, "while ready", []int{http.StatusOK, http.StatusOK, http.StatusTeapot}, after)
}

func TestFailingOwnRoutesFailTheRoutes(t *testing.T) {
	broken := func(trace.TracerProvider) (*http.ServeMux, error) {
		return nil, errRoutes
	}
	_, err := WithProbes(func() bool {
		return true
	}, broken)(apiunittest.NoopTracer{}.TracerProvider())
	if !errors.Is(err, errRoutes) {
		t.Fatalf("routes = %v, want %v", err, errRoutes)
	}
}

func TestTheHTTPLayerKeepsASignalDuringItsStart(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	notify.Send()
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{layerOn(porttest.LoopbackAddress(), netaddr.ListenAddress{}, apiunittest.HealthRoutes, logs)},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}
