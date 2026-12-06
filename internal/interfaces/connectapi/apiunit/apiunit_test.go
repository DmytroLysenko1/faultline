package apiunit

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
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

func layerOn(address, probe string, routes Routes, logs *logtest.Buffer) rolestack.Layer {
	return Layer(&Config{
		Address:   address,
		OTLPProbe: probe,
		Tracer:    apiunittest.NoopTracer{},
		Logger:    logtest.Logger(logs),
	}, routes)
}

type fakeServing struct {
	*unit
	server httpServer
}

func (u fakeServing) Start(_ context.Context, sup rolestack.Supervisor) error {
	u.serve(sup, u.server, nil)
	return nil
}

func servingFake(logs *logtest.Buffer, server httpServer) rolestack.Layer {
	current := layerOn("", "", apiunittest.HealthRoutes, logs)
	current.Unit = fakeServing{
		unit:   current.Unit.(*unit),
		server: server,
	}
	return current
}

func newFakeAPI(events *logtest.EventLog) *httpstoptest.Server {
	return httpstoptest.NewServer(events, component, http.ErrServerClosed)
}

func TestTheHTTPLayerServesUntilStopped(t *testing.T) {
	logs := &logtest.Buffer{}
	address := porttest.Free(t)
	running := rolestacktest.Run(t, logs, layerOn(address, "", apiunittest.HealthRoutes, logs))
	client := &http.Client{}
	if status := getStatus(t, client, address); status != http.StatusOK {
		t.Errorf("GET %s = %d, want %d", apiunittest.HealthPath, status, http.StatusOK)
	}
	client.CloseIdleConnections()
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	var dialer net.Dialer
	if connection, err := dialer.DialContext(t.Context(), porttest.Network, address); err == nil {
		closeErr := connection.Close()
		t.Fatalf("the stopped API still accepts connections (close: %v)", closeErr)
	}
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
		server := httpstoptest.NewServer(&logtest.EventLog{}, component, errServe)
		running := rolestacktest.Run(t, logs, servingFake(logs, server))
		rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)
		assertStopFailure(t, logs, errServe)
	})
}

func startedAPI(t *testing.T, address, probe string, routes Routes) map[string]any {
	t.Helper()
	logs := &logtest.Buffer{}
	rolestacktest.Run(t, logs, layerOn(address, probe, routes, logs)).Stop()
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
	failed := logs.All(t, rolestack.EventStartFailed)
	if len(failed) == 0 {
		return nil
	}
	return failed[0]
}

func assertStopFailure(t *testing.T, logs *logtest.Buffer, want error) {
	t.Helper()
	failed := logs.Event(t, rolestack.EventLayerStopFailed)
	if !strings.Contains(failed["error"].(string), want.Error()) {
		t.Errorf("stop failure %v, want %v", failed, want)
	}
}

func TestTheOTLPProbeLeavesItsPortFree(t *testing.T) {
	probe := porttest.Free(t)
	if failed := startedAPI(t, porttest.Loopback, probe, apiunittest.HealthRoutes); failed != nil {
		t.Fatalf("start failed: %v", failed)
	}
	porttest.AssertFree(t, probe, "")
}

func TestABusyAPIPortFailsTheListenStage(t *testing.T) {
	busy := porttest.Occupy(t)
	failed := startedAPI(t, busy, "", apiunittest.HealthRoutes)
	if failed["stage"] != stageListen || !strings.Contains(failed["error"].(string), busy) {
		t.Fatalf("start failure %v, want the %s stage naming %s", failed, stageListen, busy)
	}
}

func TestABusyOTLPPortFailsBeforeTheAPIServes(t *testing.T) {
	address, busy := porttest.Free(t), porttest.Occupy(t)
	failed := startedAPI(t, address, busy, apiunittest.HealthRoutes)
	if failed["stage"] != stageProbe || !strings.Contains(failed["error"].(string), busy) {
		t.Fatalf("start failure %v, want the %s stage naming %s", failed, stageProbe, busy)
	}
	porttest.AssertFree(t, address, busy)
}

func TestBrokenRoutesFreeTheAPIPort(t *testing.T) {
	address := porttest.Free(t)
	failed := startedAPI(t, address, "", brokenRoutes)
	if failed["stage"] != stageRoutes || !strings.Contains(failed["error"].(string), errRoutes.Error()) {
		t.Fatalf("start failure %v, want the %s stage carrying %v", failed, stageRoutes, errRoutes)
	}
	porttest.AssertFree(t, address, "")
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
		difftest.Assert(t, "server calls", []string{component + ".shutdown", component + ".close"}, events.List())
		difftest.Assert(t, "forced_stop lines", []map[string]any{{
			"level": logtest.LevelWarn,
			"layer": layerName,
		}},
			logtest.Picked(logs.All(t, rolestack.EventForcedStop), "level", "layer"))
	})
}

type unclosableServer struct {
	*httpstoptest.Server
}

func (s unclosableServer) Close() error {
	s.Events.Add(s.Name + ".close")
	return nil
}

func TestAClosedServerThatKeepsServingIsAbandonedWithoutAForcedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		inner := newFakeAPI(&logtest.EventLog{})
		inner.HangShutdown = true
		running := rolestacktest.Run(t, logs, servingFake(logs, unclosableServer{inner}))
		code := running.Stop()
		inner.Release()
		synctest.Wait()
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		assertStopFailure(t, logs, fmt.Errorf("%w: %w", ctxtime.ErrStepAbandoned, context.DeadlineExceeded))
		difftest.Assert(t, "forced_stop lines", []map[string]any(nil),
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
	current := layerOn("", "", apiunittest.HealthRoutes, &logtest.Buffer{})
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
		Layers: []rolestack.Layer{layerOn(porttest.Loopback, "", apiunittest.HealthRoutes, logs)},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}
