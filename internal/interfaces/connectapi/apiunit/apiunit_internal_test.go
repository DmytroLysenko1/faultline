package apiunit

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type serverBounds struct {
	Read  time.Duration
	Write time.Duration
	Stall time.Duration
}

func TestTheAPIServerOfTheLayerIsBounded(t *testing.T) {
	config := &Config{
		Tracer: apiunittest.NoopTracer{},
		Logger: logtest.Logger(&logtest.Buffer{}),
	}
	built, err := config.newServer(apiunittest.HealthRoutes)
	if err != nil {
		t.Fatalf("newServer: %v", err)
	}
	got := serverBounds{
		Read:  built.ReadTimeout,
		Write: built.WriteTimeout,
	}
	if built.HTTP2 != nil {
		got.Stall = built.HTTP2.WriteByteTimeout
	}
	want := serverBounds{
		Read:  30 * time.Second,
		Write: 60 * time.Second,
		Stall: 30 * time.Second,
	}
	difftest.Assert(t, "bounds of the api server", want, got)
}

type panickingGraph struct{}

func (panickingGraph) Execute(context.Context) (*topology.Snapshot, error) {
	panic("no graph")
}

func TestAPanicOfTheAPIReachesTheLogOfTheLayer(t *testing.T) {
	logs := &logtest.Buffer{}
	config := &Config{
		ResponseBudget: graphResponseBudget,
		Tracer:         apiunittest.NoopTracer{},
		Logger:         logtest.Logger(logs),
	}
	built, err := config.newServer(routesOf(graphservice.NewHandler(panickingGraph{}, slog.New(slog.DiscardHandler))))
	if err != nil {
		t.Fatalf("newServer: %v", err)
	}
	server := porttest.UnstartedServer(t, built.Handler)
	server.Start()
	client := faultlinev1connect.NewGraphServiceClient(server.Client(), server.URL)
	_, err = client.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	difftest.Assert(t, "code of the answer", connect.CodeInternal, connect.CodeOf(err))
	want := []map[string]any{
		{
			"msg":   "api.panic",
			"panic": "no graph",
		},
	}
	difftest.Assert(t, "log of the layer", want, logtest.Picked(logs.Records(t), "msg", "panic"))
}
