package apiunit

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"connectrpc.com/connect"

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
		Logger:         logger,
	}
	built, err := config.newServer(routesOf(graphservice.NewHandler(oneServiceGraph{}, logger)))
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

func routesOf(service *graphservice.Handler) Routes {
	return WithProbes(func() bool {
		return true
	}, graphRoutes(&Graph{
		Service: service,
	}))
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

func TestAGraphServerWithoutAResponseBudgetIsRefused(t *testing.T) {
	logger := logtest.Logger(&logtest.Buffer{})
	config := &Config{
		ResponseBudget: noResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Logger:         logger,
	}
	_, err := config.newServer(routesOf(graphservice.NewHandler(oneServiceGraph{}, logger)))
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
				Logger:         logger,
			}, &Graph{
				Service:  graphservice.NewHandler(oneServiceGraph{}, logger),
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
		Logger:         logger,
	}, &Graph{
		Service:  graphservice.NewHandler(oneServiceGraph{}, logger),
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
