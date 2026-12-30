package checkpoint_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"

	"connectrpc.com/connect"
	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/query"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/journaltest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	bufferBytes      = 256 << 10
	journalBytes     = 64 << 20
	journalBatches   = 64
	journalIdleAfter = 35 * time.Second
	callerSpan       = 1
	calleeSpan       = 2
	pollInterval     = 10 * time.Millisecond
	visibleDeadline  = 5 * time.Second
	attrServiceName  = "service.name"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type system struct {
	journal  *journaltest.Memory
	otlp     *otlp.Ingest
	serving  sync.WaitGroup
	pipeline sync.WaitGroup
	runErr   error
	drain    func() error
	exporter ptraceotlp.GRPCClient
	graphs   faultlinev1connect.GraphServiceClient
}

func start(t *testing.T) *system {
	t.Helper()
	clock := clocktest.Fixed{
		At: time.Unix(0, 0),
	}
	journal, err := journaltest.NewMemory(journaltest.Limits{
		MaxBytes:   journalBytes,
		MaxBatches: journalBatches,
		IdleAfter:  journalIdleAfter,
	}, clock)
	if err != nil {
		t.Fatalf("journaltest.NewMemory: %v", err)
	}
	built := &system{
		journal: journal,
	}
	store := built.startPipeline(t)
	built.graphs = startAPI(t, store)
	built.exporter = built.startOTLP(t)
	built.drain = sync.OnceValue(built.stop)
	t.Cleanup(func() {
		if err := built.drain(); err != nil {
			t.Errorf("drain at cleanup: %v", err)
		}
	})
	return built
}

func (s *system) startPipeline(t *testing.T) *memgraph.Store {
	t.Helper()
	builder := processingtest.NewBuilder(t)
	store, err := memgraph.New(builder.Snapshot())
	if err != nil {
		t.Fatalf("memgraph.New: %v", err)
	}
	pipeline := processingtest.NewPipeline(t, s.journal, builder, store, clock.System{})
	s.pipeline.Go(func() {
		s.runErr = pipeline.Run(t.Context())
	})
	return store
}

func startAPI(t *testing.T, store *memgraph.Store) faultlinev1connect.GraphServiceClient {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	options := connectapi.DefaultOptions(logger)
	options.Unserved = apiunittest.Unserved(t, logger)
	options.Clock = clock.System{}
	mux, err := connectapi.NewMux(graphservice.NewHandler(query.NewGetGraph(store), clock.System{}, logger), &options)
	if err != nil {
		t.Fatalf("NewMux: %v", err)
	}
	server := porttest.UnstartedServer(t, mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	return faultlinev1connect.NewGraphServiceClient(server.Client(), server.URL, connect.WithGRPC())
}

func (s *system) startOTLP(t *testing.T) ptraceotlp.GRPCClient {
	t.Helper()
	clock := clocktest.Fixed{
		At: time.Unix(0, 0),
	}
	settings := otlp.DefaultOptions(slog.New(slog.DiscardHandler), clock)
	accept := ingest.NewAcceptBatch(s.journal, nil)
	listener := otlptest.ListenInMemory(bufferBytes)
	received, err := otlp.NewIngest(t.Context(), accept, otlp.Guards{
		Tap:       otlp.NewTap(otlptest.Admitting(), settings),
		Admission: otlptest.Gate(t, otlp.AdmissionLimits(otlp.MaxRequestsPerSecond)),
		GRPC:      otlptest.Limited(t, listener, otlp.ConnectionLimits(otlp.DefaultMaxConnections), clock),
	}, settings)
	if err != nil {
		t.Fatalf("NewIngest: %v", err)
	}
	s.otlp = received
	s.serving.Go(func() {
		if err := s.otlp.ServeGRPC(); err != nil {
			t.Errorf("ServeGRPC: %v", err)
		}
	})
	conn, err := grpc.NewClient(otlptest.BufconnAddress,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		otlptest.WithTestToken(),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return ptraceotlp.NewGRPCClient(conn)
}

func (s *system) stop() error {
	drainErr := s.otlp.Shutdown(context.Background())
	s.serving.Wait()
	s.journal.Close()
	s.pipeline.Wait()
	return errors.Join(drainErr, s.runErr)
}

func callRequest() ptraceotlp.ExportRequest {
	traces := ptrace.NewTraces()
	appendSpan(traces, processingtest.Caller, ptrace.SpanKindClient, callerSpan, 0)
	appendSpan(traces, processingtest.Callee, ptrace.SpanKindServer, calleeSpan, callerSpan)
	return ptraceotlp.NewExportRequestFromTraces(traces)
}

func appendSpan(traces ptrace.Traces, service string, kind ptrace.SpanKind, spanID, parentID byte) {
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	resourceSpans.Resource().Attributes().PutStr(attrServiceName, service)
	created := resourceSpans.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	created.SetTraceID(pcommon.TraceID{
		1,
	})
	created.SetSpanID(pcommon.SpanID{
		spanID,
	})
	if parentID != 0 {
		created.SetParentSpanID(pcommon.SpanID{
			parentID,
		})
	}
	created.SetKind(kind)
}

type edge struct {
	Caller string
	Callee string
	Calls  uint64
}

func edgesOf(graph *faultlinev1.Graph) []edge {
	nodes := graph.GetNodes()
	var edges []edge
	for _, found := range graph.GetEdges() {
		edges = append(edges, edge{
			Caller: nodes[found.GetSourceIndex()].GetService().GetName(),
			Callee: nodes[found.GetTargetIndex()].GetService().GetName(),
			Calls:  found.GetCalls(),
		})
	}
	return edges
}

func waitForEdges(t *testing.T, graphs faultlinev1connect.GraphServiceClient) []edge {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), visibleDeadline)
	defer cancel()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		response, err := graphs.GetGraph(ctx, connect.NewRequest(&faultlinev1.GetGraphRequest{}))
		if err != nil {
			t.Fatalf("GetGraph while waiting %v for an edge: %v", visibleDeadline, err)
		}
		if edges := edgesOf(response.Msg.GetGraph()); len(edges) > 0 {
			return edges
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no edge visible within %v", visibleDeadline)
		case <-ticker.C:
		}
	}
}

func TestExportedCallReachesGetGraph(t *testing.T) {
	running := start(t)
	if _, err := running.exporter.Export(t.Context(), callRequest()); err != nil {
		t.Fatalf("Export: %v", err)
	}
	want := []edge{
		{
			Caller: processingtest.Caller,
			Callee: processingtest.Callee,
			Calls:  1,
		},
	}
	if diff := cmp.Diff(want, waitForEdges(t, running.graphs)); diff != "" {
		t.Errorf("edges (-want +got):\n%s", diff)
	}
	if err := running.drain(); err != nil {
		t.Errorf("Run after drain = %v, want nil", err)
	}
}
