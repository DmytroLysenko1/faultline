package graphservice_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphmap"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

var errQueryBroken = errors.New("query broken")

const roomyBudget = 1 << 30

type fakeQuery struct {
	Snapshot *topology.Snapshot
	Err      error
}

func (f *fakeQuery) Execute(_ context.Context) (*topology.Snapshot, error) {
	return f.Snapshot, f.Err
}

func getGraph(t *testing.T, handler *graphservice.Handler) (*faultlinev1.Graph, error) {
	t.Helper()
	ctx, release := graphservice.AdmittedContext(t.Context(), roomyBudget)
	defer release()
	response, err := handler.GetGraph(ctx, connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	if err != nil {
		return nil, err
	}
	return response.Msg.GetGraph(), nil
}

func TestGetGraphMapsTheSnapshot(t *testing.T) {
	snapshot := &topology.Snapshot{
		Revision:    2,
		GeneratedAt: telemetrytest.Epoch(),
		Nodes: []topology.NodeView{
			{
				ID:      graph.ServiceNodeID(telemetrytest.Service("cart")),
				Service: telemetrytest.Service("cart"),
			},
		},
	}
	want, err := graphmap.Graph(snapshot)
	if err != nil {
		t.Fatalf("graphmap.Graph: %v", err)
	}
	handler := graphservice.NewHandler(&fakeQuery{
		Snapshot: snapshot,
	}, clocktest.Fixed{}, silentLogger())
	got, err := getGraph(t, handler)
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("graph mismatch (-want +got):\n%s", diff)
	}
}

func TestGetGraphPassesContextErrors(t *testing.T) {
	tests := []struct {
		Name    string
		Args    error
		Want    connect.Code
		WantErr error
	}{
		{
			Name:    "canceled request",
			Args:    fmt.Errorf("get graph: latest snapshot: %w", context.Canceled),
			Want:    connect.CodeCanceled,
			WantErr: context.Canceled,
		},
		{
			Name:    "deadline exceeded",
			Args:    fmt.Errorf("get graph: latest snapshot: %w", context.DeadlineExceeded),
			Want:    connect.CodeDeadlineExceeded,
			WantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			var logs bytes.Buffer
			_, err := getGraph(t, graphservice.NewHandler(&fakeQuery{
				Err: tt.Args,
			}, clocktest.Fixed{}, slog.New(slog.NewTextHandler(&logs, nil))))
			if diff := cmp.Diff(tt.Want, connect.CodeOf(err)); diff != "" {
				t.Errorf("code mismatch (-want +got):\n%s", diff)
			}
			if !errors.Is(err, tt.WantErr) {
				t.Errorf("err = %v, want it to wrap %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(connect.NewError(tt.Want, tt.WantErr).Error(), err.Error()); diff != "" {
				t.Errorf("the client got more than the bare context error (-want +got):\n%s", diff)
			}
			if logs.Len() != 0 {
				t.Errorf("a client-side cancellation was logged as a failure: %s", logs.String())
			}
		})
	}
}

func danglingSnapshot() *topology.Snapshot {
	return &topology.Snapshot{
		Edges: []topology.EdgeView{
			{
				Source: "svc:shop/a",
				Target: "svc:shop/b",
			},
		},
	}
}

func TestGetGraphHidesInternalFailures(t *testing.T) {
	tests := []struct {
		Name string
		Args fakeQuery
		Want string
	}{
		{
			Name: "query failure",
			Args: fakeQuery{
				Err: errQueryBroken,
			},
			Want: "query broken",
		},
		{
			Name: "no graph yet",
			Args: fakeQuery{
				Err: query.ErrNoGraph,
			},
			Want: "no graph snapshot",
		},
		{
			Name: "edge to a missing node",
			Args: fakeQuery{
				Snapshot: danglingSnapshot(),
			},
			Want: "edge points to a missing node: svc:shop/a → svc:shop/b",
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			_, err := getGraph(t, graphservice.NewHandler(&tt.Args, clocktest.Fixed{}, logger))
			if diff := cmp.Diff(connect.CodeInternal, connect.CodeOf(err)); diff != "" {
				t.Errorf("code mismatch (-want +got):\n%s", diff)
			}
			if !errors.Is(err, graphservice.ErrInternal) {
				t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
			}
			if strings.Contains(err.Error(), tt.Want) {
				t.Errorf("the cause leaked to the client: %v", err)
			}
			for _, want := range []string{"api.get_graph_failed", tt.Want} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("log %q does not contain %q", logs.String(), want)
				}
			}
		})
	}
}

func TestARepeatedFailureIsLoggedOncePerInterval(t *testing.T) {
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(telemetrytest.Epoch())
	handler := graphservice.NewHandler(&fakeQuery{
		Err: errQueryBroken,
	}, clock, logtest.Logger(logs))
	for _, wait := range []time.Duration{0, 0, limit.LogInterval - time.Nanosecond, time.Nanosecond} {
		clock.Advance(wait)
		if _, err := getGraph(t, handler); !errors.Is(err, graphservice.ErrInternal) {
			t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
		}
	}
	want := []map[string]any{
		failureLine("other", 0),
		failureLine("other", 2),
	}
	got := logtest.Picked(logs.All(t, "api.get_graph_failed"), "level", "cause", "suppressed_requests")
	difftest.Assert(t, "failure lines", want, got)
}

func failureLine(cause string, suppressed float64) map[string]any {
	return map[string]any{
		"level":               logtest.LevelError,
		"cause":               cause,
		"suppressed_requests": suppressed,
	}
}

func TestAFailureOfAnotherCauseIsLoggedAtOnce(t *testing.T) {
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(telemetrytest.Epoch())
	graphs := &fakeQuery{}
	handler := graphservice.NewHandler(graphs, clock, logtest.Logger(logs))
	noGraph := fakeQuery{
		Err: query.ErrNoGraph,
	}
	dangling := fakeQuery{
		Snapshot: danglingSnapshot(),
	}
	broken := fakeQuery{
		Err: errQueryBroken,
	}
	for _, failing := range []fakeQuery{noGraph, noGraph, dangling, broken, noGraph} {
		*graphs = failing
		if _, err := getGraph(t, handler); !errors.Is(err, graphservice.ErrInternal) {
			t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
		}
	}
	clock.Advance(limit.LogInterval)
	if _, err := getGraph(t, handler); !errors.Is(err, graphservice.ErrInternal) {
		t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
	}
	want := []map[string]any{
		failureLine("no_graph", 0),
		failureLine("dangling_edge", 0),
		failureLine("other", 0),
		failureLine("no_graph", 2),
	}
	got := logtest.Picked(logs.All(t, "api.get_graph_failed"), "level", "cause", "suppressed_requests")
	difftest.Assert(t, "failure lines", want, got)
	difftest.Assert(t, "failures", map[string]any{
		"failed": map[string]any{
			"no_graph":      uint64(4),
			"dangling_edge": uint64(1),
			"other":         uint64(1),
		},
	}, logtest.AttrValues([]slog.Attr{handler.FailureGroup()}))
}

func silentLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
