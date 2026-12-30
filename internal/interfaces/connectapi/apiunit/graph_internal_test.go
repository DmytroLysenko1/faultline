package apiunit

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tracertest"
)

const (
	tooSmallResponseBudget = 1
	graphResponseBudget    = 1 << 20
	noResponseBudget       = 0
	limitNodes             = 1000
	limitEdges             = 5000
)

type oneServiceGraph struct{}

func (oneServiceGraph) Execute(context.Context) (*topology.Snapshot, error) {
	return &topology.Snapshot{
		Nodes: []topology.NodeView{
			{
				Node: graph.NewNode(telemetrytest.Service("cart")),
			},
		},
	}, nil
}

type refusedGraph struct {
	Code  string
	Spans int
}

func TestTheGraphIsServedWithTheBudgetAndTheTracerOfTheLayer(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	tracer := tracertest.NewRecording()
	config := &Config{
		ResponseBudget: tooSmallResponseBudget,
		Tracer:         tracer,
		Clock:          clock.System{},
		Logger:         logger,
	}
	built, err := config.newServer(routesOf(t, logger))
	if err != nil {
		t.Fatalf("newServer: %v", err)
	}
	server := porttest.UnstartedServer(t, built.Handler)
	server.Start()
	client := faultlinev1connect.NewGraphServiceClient(server.Client(), server.URL)
	_, err = client.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	got := refusedGraph{
		Code:  connect.CodeOf(err).String(),
		Spans: len(tracer.Spans.Ended()),
	}
	want := refusedGraph{
		Code:  "failed_precondition",
		Spans: 1,
	}
	difftest.Assert(t, "GetGraph under a one-byte budget", want, got)
}

func routesOf(t *testing.T, logger *slog.Logger) Routes {
	t.Helper()
	return routesTo(t, graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger), logger)
}

func routesTo(t *testing.T, service *graphservice.Handler, logger *slog.Logger) Routes {
	t.Helper()
	return WithProbes(func() bool {
		return true
	}, graphRoutes(&Graph{
		Service: service,
	}, apiunittest.Unserved(t, logger)))
}

type graphAnswer struct {
	Ready    int
	Services int
}

func TestTheGraphLayerServesTheGraphNextToItsReadiness(t *testing.T) {
	logs := &logtest.Buffer{}
	logger := logtest.Logger(logs)
	layer, err := GraphLayer(&Config{
		Address:        porttest.LoopbackAddress(),
		ResponseBudget: graphResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Clock:          clock.System{},
		Logger:         logger,
	}, &Graph{
		Service: graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger),
		Ready: func() bool {
			return false
		},
	})
	if err != nil {
		t.Fatalf("GraphLayer: %v", err)
	}
	running := rolestacktest.Run(t, logs, layer)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	client := &http.Client{}
	got := graphAnswer{
		Ready:    porttest.Status(t, client, address, connectapi.ReadyPath),
		Services: servicesOf(t, client, address),
	}
	client.CloseIdleConnections()
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	want := graphAnswer{
		Ready:    http.StatusServiceUnavailable,
		Services: 1,
	}
	difftest.Assert(t, "graph layer", want, got)
}

func servicesOf(t *testing.T, client *http.Client, address string) int {
	t.Helper()
	graphClient := faultlinev1connect.NewGraphServiceClient(client, "http://"+address)
	response, err := graphClient.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	return len(response.Msg.GetGraph().GetNodes())
}

type heldGraph struct {
	Entered chan struct{}
	Release chan struct{}
}

func (g heldGraph) Execute(ctx context.Context) (*topology.Snapshot, error) {
	g.Entered <- struct{}{}
	<-g.Release
	return oneServiceGraph{}.Execute(ctx)
}

func (g heldGraph) askedOncePerSlot(t *testing.T, client faultlinev1connect.GraphServiceClient) *sync.WaitGroup {
	t.Helper()
	asked := &sync.WaitGroup{}
	for range connectapi.MaxConcurrentGetGraph {
		asked.Go(func() {
			if _, err := client.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{})); err != nil {
				t.Errorf("GetGraph in a slot: %v", err)
			}
		})
	}
	for range connectapi.MaxConcurrentGetGraph {
		<-g.Entered
	}
	return asked
}

func TestTheGraphLayerReportsTheRequestsItRefused(t *testing.T) {
	logs := &logtest.Buffer{}
	logger := logtest.Logger(logs)
	held := heldGraph{
		Entered: make(chan struct{}),
		Release: make(chan struct{}),
	}
	layer, err := GraphLayer(&Config{
		Address:        porttest.LoopbackAddress(),
		ResponseBudget: graphResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Clock:          clock.System{},
		Logger:         logger,
	}, &Graph{
		Service: graphservice.NewHandler(held, clock.System{}, logger),
	})
	if err != nil {
		t.Fatalf("GraphLayer: %v", err)
	}
	running := rolestacktest.Run(t, logs, layer)
	client := &http.Client{}
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	graphs := faultlinev1connect.NewGraphServiceClient(client, "http://"+address)
	asked := held.askedOncePerSlot(t, graphs)
	_, refused := graphs.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	close(held.Release)
	asked.Wait()
	client.CloseIdleConnections()
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	difftest.Assert(t, "code past the last slot", connect.CodeResourceExhausted, connect.CodeOf(refused))
	want := map[string]any{
		"api": map[string]any{
			"refused": map[string]any{
				"slots":           uint64(1),
				"response_budget": uint64(0),
			},
			"deadline_exceeded": map[string]any{
				"body":   uint64(0),
				"graph":  uint64(0),
				"answer": uint64(0),
			},
			"panics": uint64(0),
			"failed": map[string]any{
				"no_graph":      uint64(0),
				"dangling_edge": uint64(0),
				"other":         uint64(0),
			},
		},
	}
	difftest.Assert(t, "stats of the api", want, logtest.AttrValues(layer.StatsGroups(t.Context())))
}

type failsThenPanics struct {
	asked atomic.Int64
}

func (g *failsThenPanics) Execute(ctx context.Context) (*topology.Snapshot, error) {
	if g.asked.Add(1) == 1 {
		return nil, query.ErrNoGraph
	}
	return panickingGraph{}.Execute(ctx)
}

func TestTheGraphLayerReportsItsFailuresAndPanics(t *testing.T) {
	logs := &logtest.Buffer{}
	logger := logtest.Logger(logs)
	layer, err := GraphLayer(&Config{
		Address:        porttest.LoopbackAddress(),
		ResponseBudget: graphResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Clock:          clock.System{},
		Logger:         logger,
	}, &Graph{
		Service: graphservice.NewHandler(&failsThenPanics{}, clock.System{}, logger),
	})
	if err != nil {
		t.Fatalf("GraphLayer: %v", err)
	}
	running := rolestacktest.Run(t, logs, layer)
	client := &http.Client{}
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	graphs := faultlinev1connect.NewGraphServiceClient(client, "http://"+address)
	for range 3 {
		_, failed := graphs.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
		difftest.Assert(t, "code of the answer", connect.CodeInternal, connect.CodeOf(failed))
	}
	client.CloseIdleConnections()
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	want := map[string]any{
		"panics": uint64(2),
		"failed": map[string]any{
			"no_graph":      uint64(1),
			"dangling_edge": uint64(0),
			"other":         uint64(0),
		},
	}
	stats, grouped := logtest.AttrValues(layer.StatsGroups(t.Context()))["api"].(map[string]any)
	if !grouped {
		t.Fatalf("the stats have no group of the api")
	}
	difftest.Assert(t, "failures of the api", want, logtest.PickedValues(stats, "panics", "failed"))
}

func TestTheGraphLayerNeedsAClock(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	_, err := GraphLayer(&Config{
		ResponseBudget: graphResponseBudget,
		Logger:         logger,
	}, &Graph{
		Service: graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger),
	})
	if !errors.Is(err, limit.ErrDependencyMissing) {
		t.Errorf("GraphLayer without a clock = %v, want %v", err, limit.ErrDependencyMissing)
	}
}

func TestAGraphServerWithoutAResponseBudgetIsRefused(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	config := &Config{
		ResponseBudget: noResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Clock:          clock.System{},
		Logger:         logger,
	}
	_, err := config.newServer(routesOf(t, logger))
	if !errors.Is(err, graphservice.ErrInvalidBudget) {
		t.Errorf("newServer with a %d-byte budget = %v, want %v", noResponseBudget, err, graphservice.ErrInvalidBudget)
	}
}

func TestTheGraphLayerRefusesABudgetBelowTheWorstResponseAtItsLimits(t *testing.T) {
	worst := graphservice.ResponseWeight(limitNodes, limitEdges)
	tests := []struct {
		name    string
		args    int64
		wantErr error
	}{
		{
			name: "a budget that holds the worst response",
			args: worst,
		},
		{
			name:    "a budget one byte short of the worst response",
			args:    worst - 1,
			wantErr: fielderr.ErrBelow,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := logtest.Logger(&logtest.Buffer{})
			_, err := GraphLayer(&Config{
				ResponseBudget: tt.args,
				Clock:          clock.System{},
				Logger:         logger,
			}, &Graph{
				Service:  graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger),
				MaxNodes: limitNodes,
				MaxEdges: limitEdges,
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "refused field", refusedField(tt.wantErr), fieldOf(err))
		})
	}
}

func TestTheGraphLayerReportsItsBudgetAndItsAddressTogether(t *testing.T) {
	shared := netaddr.ListenAddress{
		Host: "127.0.0.1",
		Port: "4317",
	}
	logger := logtest.Logger(&logtest.Buffer{})
	_, err := GraphLayer(&Config{
		Address:        shared,
		OTLPProbes:     []netaddr.Listener{otlpAt(shared)},
		ResponseBudget: tooSmallResponseBudget,
		Clock:          clock.System{},
		Logger:         logger,
	}, &Graph{
		Service:  graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger),
		MaxNodes: limitNodes,
		MaxEdges: limitEdges,
	})

	if !errors.Is(err, fielderr.ErrBelow) || !errors.Is(err, netaddr.ErrSameAddress) {
		t.Errorf("GraphLayer = %v, want both %v and %v", err, fielderr.ErrBelow, netaddr.ErrSameAddress)
	}
}

func refusedField(wantErr error) fielderr.Name {
	if wantErr == nil {
		return ""
	}
	return graphservice.FieldResponseBudget
}

func fieldOf(err error) fielderr.Name {
	invalid, ok := errors.AsType[*fielderr.Error](err)
	if !ok {
		return ""
	}
	return invalid.Field
}

func TestTheGraphLayerBudgetsItsResponses(t *testing.T) {
	const (
		budget           = 256 << 20
		leastAtTheLimits = 25_802_560
	)
	logger := logtest.Logger(&logtest.Buffer{})
	layer, err := GraphLayer(&Config{
		ResponseBudget: budget,
		Clock:          clock.System{},
		Logger:         logger,
	}, &Graph{
		Service:  graphservice.NewHandler(oneServiceGraph{}, clock.System{}, logger),
		MaxNodes: limitNodes,
		MaxEdges: limitEdges,
	})
	if err != nil {
		t.Fatalf("GraphLayer: %v", err)
	}
	want := []membudget.Contribution{
		{
			Name:  "api responses",
			Bytes: budget,
			Remedies: []membudget.Remedy{
				membudget.LowerTo(graphservice.FieldResponseBudget, membudget.Share{
					Bytes: budget,
					Least: leastAtTheLimits,
				}),
			},
		},
	}
	difftest.Assert(t, "contributions", want, layer.Contributions())
}
