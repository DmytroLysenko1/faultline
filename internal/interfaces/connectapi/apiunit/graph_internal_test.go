package apiunit

import (
	"context"
	"errors"
	"net/http"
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
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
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
	server := porttest.UnstartedServer(t, handler)
	server.Start()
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
	logger := logtest.Logger(logs)
	layer, err := GraphLayer(&Config{
		Address:        porttest.LoopbackAddress(),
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
	if err != nil {
		t.Fatalf("GraphLayer: %v", err)
	}
	running := rolestacktest.Run(t, logs, layer)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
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
				Logger:         logger,
			}, &Graph{
				Service:  graphservice.NewHandler(oneServiceGraph{}, logger),
				Clock:    clock.System{},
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
		Logger:         logger,
	}, &Graph{
		Service:  graphservice.NewHandler(oneServiceGraph{}, logger),
		Clock:    clock.System{},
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
