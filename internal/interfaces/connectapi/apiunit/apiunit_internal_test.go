package apiunit

import (
	"context"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type serverBounds struct {
	ReadHeader time.Duration
	Read       time.Duration
	Write      time.Duration
	Idle       time.Duration
	Stall      time.Duration
}

func boundsOf(server *http.Server) serverBounds {
	bounds := serverBounds{
		ReadHeader: server.ReadHeaderTimeout,
		Read:       server.ReadTimeout,
		Write:      server.WriteTimeout,
		Idle:       server.IdleTimeout,
	}
	if server.HTTP2 != nil {
		bounds.Stall = server.HTTP2.WriteByteTimeout
	}
	return bounds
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
	bounded := connectapi.NewServer(http.NotFoundHandler(), new(connectapi.DefaultOptions(config.Logger)))
	difftest.Assert(t, "bounds of the api server", boundsOf(bounded), boundsOf(built))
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
		Clock:          clock.System{},
		Logger:         logtest.Logger(logs),
	}
	service := graphservice.NewHandler(panickingGraph{}, clock.System{}, slog.New(slog.DiscardHandler))
	built, err := config.newServer(routesTo(t, service, config.Logger))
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
			"msg":  "api.panic",
			"type": "string",
		},
	}
	difftest.Assert(t, "log of the layer", want, logtest.Picked(logs.Records(t), "msg", "type"))
}
