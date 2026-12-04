package main

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const tooSmallResponseBudget = 1

func TestTheAPIServesWithinTheConfiguredResponseBudget(t *testing.T) {
	store, err := memgraph.New(&topology.Snapshot{
		Nodes: []topology.NodeView{
			{
				Node: graph.NewNode(telemetrytest.Service("cart")),
			},
		},
	})
	if err != nil {
		t.Fatalf("memgraph.New: %v", err)
	}
	logger := logtest.Logger(&logtest.Buffer{})
	routes := graphRoutes(store, tooSmallResponseBudget, clock.System{}, logger)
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
