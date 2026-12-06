package apiunit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
)

const (
	tooSmallResponseBudget = 1
	graphResponseBudget    = 1 << 20
	noResponseBudget       = 0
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

func TestTheGraphRoutesServeWithinTheLayersResponseBudget(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	config := &Config{
		ResponseBudget: tooSmallResponseBudget,
		Logger:         logger,
	}
	routes := graphRoutes(config, &Graph{
		Service: graphservice.NewHandler(oneServiceGraph{}, logger),
		Clock:   clock.System{},
	})
	handler, err := routes(noop.NewTracerProvider())
	if err != nil {
		t.Fatalf("graphRoutes: %v", err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := faultlinev1connect.NewGraphServiceClient(server.Client(), server.URL)
	_, err = client.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("GetGraph with a %d-byte budget = %v, want failed_precondition", tooSmallResponseBudget, err)
	}
}

type graphAnswer struct {
	Ready    int
	Services int
}

func TestTheGraphLayerServesTheGraphNextToItsReadiness(t *testing.T) {
	logs := &logtest.Buffer{}
	address := porttest.Free(t)
	logger := logtest.Logger(logs)
	layer := GraphLayer(&Config{
		Address:        address,
		ResponseBudget: graphResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Logger:         logger,
	}, &Graph{
		Service: graphservice.NewHandler(oneServiceGraph{}, logger),
		Ready: func() bool {
			return false
		},
		Clock: clock.System{},
	})
	running := rolestacktest.Run(t, logs, layer)
	client := &http.Client{}
	got := graphAnswer{
		Ready:    readyStatus(t, client, address),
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

func readyStatus(t *testing.T, client *http.Client, address string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+readyPath, http.NoBody)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", readyPath, err)
	}
	if err := response.Body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
	return response.StatusCode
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

func TestGraphRoutesWithoutAResponseBudgetFail(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	config := &Config{
		ResponseBudget: noResponseBudget,
		Logger:         logger,
	}
	routes := graphRoutes(config, &Graph{
		Service: graphservice.NewHandler(oneServiceGraph{}, logger),
		Clock:   clock.System{},
	})
	if _, err := routes(noop.NewTracerProvider()); !errors.Is(err, graphservice.ErrInvalidBudget) {
		t.Errorf("graphRoutes with a %d-byte budget = %v, want %v", noResponseBudget, err, graphservice.ErrInvalidBudget)
	}
}
