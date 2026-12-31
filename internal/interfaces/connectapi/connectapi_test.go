package connectapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	smallGraphNodes     = 200
	smallGraphEdges     = 1_000
	slowClientNodes     = 200
	slowClientPatience  = 5 * time.Minute
	slowWindow          = 64 << 10
	wideWindow          = 4 << 20
	steadyBytes         = 8 << 10
	readEvery           = time.Second
	askEvery            = 7 * time.Second
	stalledStreams      = 4
	pipeRequests        = 256
	pipeURL             = "http://api"
	enterTimeout        = 10 * time.Second
	tinySendMaxBytes    = 16
	grpcResourceStatus  = "8"
	clientTimeoutMs     = "1000"
	reflectionProcedure = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"
)

var errReaderPanicked = errors.New("reader panicked")

type staticReader struct {
	Snapshot *topology.Snapshot
}

func (r *staticReader) Latest(_ context.Context) (*topology.Snapshot, error) {
	return r.Snapshot, nil
}

type blockingReader struct {
	Snapshot *topology.Snapshot
	Entered  chan struct{}
	Release  chan struct{}
}

func (r *blockingReader) Latest(ctx context.Context) (*topology.Snapshot, error) {
	select {
	case r.Entered <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.Release:
		return r.Snapshot, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type panickingReader struct {
	Snapshot *topology.Snapshot
	Calls    atomic.Int64
}

func (r *panickingReader) Latest(_ context.Context) (*topology.Snapshot, error) {
	if r.Calls.Add(1) == 1 {
		panic(errReaderPanicked)
	}
	return r.Snapshot, nil
}

type largeThenSmallReader struct {
	Large      *topology.Snapshot
	LargeCalls int64
	Small      *topology.Snapshot
	Calls      atomic.Int64
}

func (r *largeThenSmallReader) Latest(_ context.Context) (*topology.Snapshot, error) {
	if r.Calls.Add(1) <= r.LargeCalls {
		return r.Large, nil
	}
	return r.Small, nil
}

type reader interface {
	Latest(ctx context.Context) (*topology.Snapshot, error)
}

func silentLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func defaultOptions() *connectapi.Options {
	return new(connectapi.DefaultOptions(silentLogger()))
}

type transport struct {
	Name     string
	Major    int
	Speak    func(*http.Protocols)
	Protocol connect.ClientOption
}

func speakHTTP1(protocols *http.Protocols) {
	protocols.SetHTTP1(true)
}

func speakHTTP2(protocols *http.Protocols) {
	protocols.SetUnencryptedHTTP2(true)
}

func httpVersions() map[int]func(*http.Protocols) {
	return map[int]func(*http.Protocols){
		2: speakHTTP2,
		1: speakHTTP1,
	}
}

type spokenVersions chan int

func newSpokenVersions() spokenVersions {
	return make(spokenVersions, pipeRequests)
}

func (s spokenVersions) heardBy(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		s <- request.ProtoMajor
		next.ServeHTTP(response, request)
	})
}

func (s spokenVersions) check(t *testing.T, want int) {
	t.Helper()
	got := make([]int, 0, len(s))
	for range len(s) {
		got = append(got, <-s)
	}
	if diff := cmp.Diff([]int{want}, slices.Compact(got)); diff != "" {
		t.Errorf("HTTP versions of the requests (-want +got):\n%s", diff)
	}
}

func transports() []transport {
	return []transport{
		{
			Name:     "grpc over http2",
			Major:    2,
			Speak:    speakHTTP2,
			Protocol: connect.WithGRPC(),
		},
		{
			Name:     "connect json over http2",
			Major:    2,
			Speak:    speakHTTP2,
			Protocol: connect.WithProtoJSON(),
		},
		{
			Name:     "connect json over http1.1",
			Major:    1,
			Speak:    speakHTTP1,
			Protocol: connect.WithProtoJSON(),
		},
	}
}

func newMux(tb testing.TB, graphs reader, options *connectapi.Options) *http.ServeMux {
	tb.Helper()
	served := *options
	if served.Unserved == nil {
		served.Unserved = apiunittest.Unserved(tb, options.Logger)
	}
	if served.Clock == nil {
		served.Clock = clock.System{}
	}
	mux, err := connectapi.NewMux(graphservice.NewHandler(query.NewGetGraph(graphs), clock.System{}, options.Logger), &served)
	if err != nil {
		tb.Fatalf("NewMux: %v", err)
	}
	return mux
}

func startServer(t *testing.T, handler http.Handler, speak func(*http.Protocols)) *httptest.Server {
	t.Helper()
	server := porttest.UnstartedServer(t, handler)
	protocols := new(http.Protocols)
	speak(protocols)
	server.EnableHTTP2 = protocols.UnencryptedHTTP2()
	server.StartTLS()
	return server
}

func startGraphServer(t *testing.T, graphs reader, options *connectapi.Options) *httptest.Server {
	t.Helper()
	return startServer(t, newMux(t, graphs, options), speakHTTP2)
}

func client(server *httptest.Server, options ...connect.ClientOption) faultlinev1connect.GraphServiceClient {
	return faultlinev1connect.NewGraphServiceClient(server.Client(), server.URL, options...)
}

func uncompressed(protocol connect.ClientOption) []connect.ClientOption {
	return []connect.ClientOption{
		protocol,
		connect.WithAcceptCompression("gzip", nil, nil),
	}
}

func getGraph(ctx context.Context, graphs faultlinev1connect.GraphServiceClient) (*faultlinev1.Graph, error) {
	response, err := graphs.GetGraph(ctx, connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	if err != nil {
		return nil, err
	}
	return response.Msg.GetGraph(), nil
}

func smallSnapshot() *topology.Snapshot {
	frontend := telemetrytest.Service("frontend")
	cart := telemetrytest.Service("cart")
	window := telemetrytest.Epoch()
	return &topology.Snapshot{
		Revision:       4,
		GeneratedAt:    telemetrytest.Epoch().Add(time.Second),
		WindowSize:     smallWindow,
		Watermark:      window,
		WatermarkKnown: true,
		Nodes: []topology.NodeView{
			{
				Node:  graph.NewNode(cart),
				Live:  smallSummary(red.PaneEarly, window, 0),
				Final: smallSummary(red.PaneOnTime, window.Add(-smallWindow), 1),
			},
			{
				ID:                    graph.ServiceNodeID(frontend),
				Service:               frontend,
				UnansweredCalls:       2,
				UnansweredFailedCalls: 1,
			},
		},
		Edges: []topology.EdgeView{
			{
				Source:      graph.ServiceNodeID(frontend),
				Target:      graph.ServiceNodeID(cart),
				Calls:       12,
				FailedCalls: 3,
				Final:       smallSummary(red.PaneLate, window.Add(-smallWindow), 2),
			},
		},
	}
}

const (
	smallWindow  = 10 * time.Second
	smallLatency = 7 * time.Millisecond
)

func smallSummary(kind red.PaneKind, start time.Time, revision uint32) red.WindowStats {
	return red.WindowStats{
		StartUnixNano:  start.UnixNano(),
		Kind:           kind,
		Revision:       revision,
		Requests:       12,
		Failed:         3,
		LatencySamples: 12,
		P50:            smallLatency,
		P95:            smallLatency,
		P99:            smallLatency,
		Observed:       smallWindow,
	}
}

func TestProtocolsReturnTheSameGraph(t *testing.T) {
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions())
	want, err := getGraph(t.Context(), client(server, connect.WithGRPC()))
	if err != nil {
		t.Fatalf("gRPC GetGraph: %v", err)
	}
	if len(want.GetNodes()) != 2 || len(want.GetEdges()) != 1 || want.GetEdges()[0].GetFinal() == nil ||
		want.GetNodes()[0].GetLive() == nil || want.GetWatermark() == nil {
		t.Fatalf("gRPC graph is incomplete: %v", want)
	}
	protocols := map[string][]connect.ClientOption{
		"connect proto": nil,
		"connect json": {
			connect.WithProtoJSON(),
		},
	}
	for name, options := range protocols {
		t.Run(name, func(t *testing.T) {
			got, err := getGraph(t.Context(), client(server, options...))
			if err != nil {
				t.Fatalf("GetGraph: %v", err)
			}
			if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
				t.Errorf("graph differs from gRPC (-grpc +%s):\n%s", name, diff)
			}
		})
	}
}

func TestFifthConcurrentRequestIsRejectedWithRetryInfo(t *testing.T) {
	for _, tt := range transports() {
		t.Run(tt.Name, func(t *testing.T) {
			graphs := &blockingReader{
				Snapshot: smallSnapshot(),
				Entered:  make(chan struct{}, connectapi.MaxConcurrentGetGraph),
				Release:  make(chan struct{}),
			}
			release := sync.OnceFunc(func() {
				close(graphs.Release)
			})
			spoken := newSpokenVersions()
			server := startServer(t, spoken.heardBy(newMux(t, graphs, defaultOptions())), tt.Speak)
			graphClient := client(server, tt.Protocol)
			t.Cleanup(release)
			results := occupyAllSlots(t, graphs, graphClient)
			fifth, cancel := context.WithTimeout(t.Context(), enterTimeout)
			_, err := getGraph(fifth, graphClient)
			cancel()
			release()
			checkRetryable(t, err)
			for range connectapi.MaxConcurrentGetGraph {
				if err := <-results; err != nil {
					t.Errorf("one of the first %d requests failed: %v", connectapi.MaxConcurrentGetGraph, err)
				}
			}
			spoken.check(t, tt.Major)
		})
	}
}

func occupyAllSlots(
	t *testing.T,
	graphs *blockingReader,
	graphClient faultlinev1connect.GraphServiceClient,
) <-chan error {
	t.Helper()
	results := make(chan error, connectapi.MaxConcurrentGetGraph)
	for range connectapi.MaxConcurrentGetGraph {
		go func() {
			_, err := getGraph(t.Context(), graphClient)
			results <- err
		}()
	}
	for range connectapi.MaxConcurrentGetGraph {
		select {
		case <-graphs.Entered:
		case err := <-results:
			t.Fatalf("a request ended before it took a slot: %v", err)
		case <-time.After(enterTimeout):
			t.Fatalf("requests did not take the slots within %v", enterTimeout)
		}
	}
	return results
}

func checkRetryable(t *testing.T, err error) {
	t.Helper()
	if diff := cmp.Diff(connect.CodeResourceExhausted, connect.CodeOf(err)); diff != "" {
		t.Fatalf("code mismatch (-want +got):\n%s", diff)
	}
	if !strings.Contains(err.Error(), limit.ErrTooManyRequests.Error()) {
		t.Errorf("err = %v, want the too-many-requests message", err)
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("err %T is not a *connect.Error", err)
	}
	var delays []time.Duration
	for _, detail := range connectErr.Details() {
		value, err := detail.Value()
		if err != nil {
			t.Fatalf("error detail: %v", err)
		}
		if info, ok := value.(*errdetails.RetryInfo); ok {
			delays = append(delays, info.GetRetryDelay().AsDuration())
		}
	}
	if diff := cmp.Diff([]time.Duration{time.Second}, delays); diff != "" {
		t.Errorf("retry info mismatch (-want +got):\n%s", diff)
	}
}

func TestSlowRequestEndsWithDeadlineExceeded(t *testing.T) {
	for _, tt := range transports() {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				options := defaultOptions()
				options.Timeout = changedTimeout
				server := servePipes(t, &blockingReader{
					Entered: make(chan struct{}, 1),
				}, options)
				graphs := faultlinev1connect.NewGraphServiceClient(&http.Client{
					Transport: server.transport(t, tt.Speak),
				}, pipeURL, tt.Protocol)
				_, err := getGraph(t.Context(), graphs)
				if diff := cmp.Diff(connect.CodeDeadlineExceeded, connect.CodeOf(err)); diff != "" {
					t.Errorf("code of %v (-want +got):\n%s", err, diff)
				}
				server.Served.checkAfter(t, 1, changedTimeout)
				server.Spoken.check(t, tt.Major)
			})
		})
	}
}

func TestPanicBecomesInternalAndServerKeepsServing(t *testing.T) {
	graphs := &panickingReader{
		Snapshot: smallSnapshot(),
	}
	graphClient := client(startGraphServer(t, graphs, defaultOptions()), connect.WithGRPC())
	_, err := getGraph(t.Context(), graphClient)
	if diff := cmp.Diff(connect.CodeInternal, connect.CodeOf(err)); diff != "" {
		t.Fatalf("code mismatch (-want +got):\n%s", diff)
	}
	message := err.Error()
	if !strings.Contains(message, graphservice.ErrInternal.Error()) || strings.Contains(message, errReaderPanicked.Error()) {
		t.Errorf("err = %v, want the generic panic message without the panic value", err)
	}
	if _, err := getGraph(t.Context(), graphClient); err != nil {
		t.Errorf("GetGraph after a panic: %v", err)
	}
}

func TestDefaultOptions(t *testing.T) {
	logger := silentLogger()
	want := connectapi.Options{
		Timeout:                 30 * time.Second,
		SendTimeout:             30 * time.Second,
		SendMaxBytes:            192 << 20,
		ReadMaxBytes:            1 << 20,
		MaxConcurrent:           4,
		MaxConcurrentReflection: 2,
		ResponseBudget:          256 << 20,
		Logger:                  logger,
		TracerProvider:          noop.NewTracerProvider(),
	}
	got := connectapi.DefaultOptions(logger)
	if diff := cmp.Diff(want, got, cmpopts.IgnoreFields(connectapi.Options{}, "Logger")); diff != "" {
		t.Errorf("options mismatch (-want +got):\n%s", diff)
	}
	if got.Logger != logger {
		t.Errorf("options carry another logger")
	}
}

func TestAnAPIWithoutUnservedOrAClockIsNotBuilt(t *testing.T) {
	handler := graphservice.NewHandler(query.NewGetGraph(&staticReader{}), clock.System{}, silentLogger())
	withoutUnserved := defaultOptions()
	withoutUnserved.Clock = clock.System{}
	withoutClock := defaultOptions()
	withoutClock.Unserved = apiunittest.Unserved(t, silentLogger())
	for _, options := range []*connectapi.Options{withoutUnserved, withoutClock} {
		if _, err := connectapi.NewMux(handler, options); !errors.Is(err, connectapi.ErrDependencyMissing) {
			t.Errorf("NewMux = %v, want %v", err, connectapi.ErrDependencyMissing)
		}
	}
}

func TestResponseLargerThanSendLimitIsRejected(t *testing.T) {
	options := defaultOptions()
	options.SendMaxBytes = tinySendMaxBytes
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, options)
	_, err := getGraph(t.Context(), client(server, uncompressed(connect.WithGRPC())...))
	if diff := cmp.Diff(connect.CodeResourceExhausted, connect.CodeOf(err)); diff != "" {
		t.Errorf("code mismatch (-want +got):\n%s", diff)
	}
}

func TestRequestLargerThanReadLimitIsRejected(t *testing.T) {
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions())
	body := `{"padding":"` + strings.Repeat("x", connectapi.ReadMaxBytes) + `"}`
	reply := postConnectJSON(t, server, faultlinev1connect.GraphServiceGetGraphProcedure, body)
	if !strings.Contains(reply, `"code":"resource_exhausted"`) {
		t.Errorf("reply %s is not resource_exhausted", reply)
	}
}

func TestReflectionRequestLargerThanReadLimitIsRejected(t *testing.T) {
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions())
	frame := otlptest.GRPCMessage(t, make([]byte, connectapi.ReadMaxBytes+1), false)
	request := newPost(t, server.URL+reflectionProcedure, bytes.NewReader(frame))
	request.Header.Set("Content-Type", "application/grpc")
	request.Header.Set("Te", "trailers")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer closeBody(t, response)
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if diff := cmp.Diff(grpcResourceStatus, otlptest.GRPCStatus(response)); diff != "" {
		t.Errorf("grpc-status mismatch (-want +got):\n%s", diff)
	}
}

func TestSlowClientReleasesTheSlotAfterTheWriteTimeout(t *testing.T) {
	for major, speak := range httpVersions() {
		t.Run(fmt.Sprintf("http%d", major), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := serveLargeGraphs(t, 1)
				server.stall(t, server.transport(t, speak))
				server.Served.checkAfter(t, 1, connectapi.RequestTimeout+connectapi.SendTimeout)
				server.Spoken.check(t, major)
				server.checkFreeSlot(t)
			})
		})
	}
}

type download struct {
	Whole bool
	Held  time.Duration
}

func TestAReaderGetsTheWholeGraphWithinTheWriteTimeout(t *testing.T) {
	type args struct {
		resume time.Duration
		chunk  int64
	}
	tests := []struct {
		name string
		args args
		want download
	}{
		{
			name: "it resumes a second before the timeout",
			args: args{
				resume: connectapi.RequestTimeout + connectapi.SendTimeout - time.Second,
				chunk:  math.MaxInt64,
			},
			want: download{
				Whole: true,
				Held:  connectapi.RequestTimeout + connectapi.SendTimeout - time.Second,
			},
		},
		{
			name: "it reads steadily and needs longer",
			args: args{
				chunk: steadyBytes,
			},
			want: download{
				Held: connectapi.RequestTimeout + connectapi.SendTimeout,
			},
		},
	}
	for _, tt := range tests {
		for major, speak := range httpVersions() {
			t.Run(fmt.Sprintf("%s http%d", tt.name, major), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					server := serveLargeGraphs(t, 1)
					reply := server.stall(t, server.transport(t, speak))
					var body bytes.Buffer
					var err error
					waittest.EventuallyEvery(t, "the end of the body", slowClientPatience, readEvery, func() bool {
						if time.Since(server.Served.Started) < tt.args.resume {
							return false
						}
						_, err = io.CopyN(&body, reply, tt.args.chunk)
						return err != nil
					})
					got := download{
						Whole: errors.Is(err, io.EOF) && nodesOf(body.Bytes()) == slowClientNodes,
						Held:  server.Served.next(t),
					}
					if diff := cmp.Diff(tt.want, got); diff != "" {
						t.Errorf("%d bytes, then %v (-want +got):\n%s", body.Len(), err, diff)
					}
					server.Spoken.check(t, major)
				})
			})
		}
	}
}

func nodesOf(body []byte) int {
	var reply faultlinev1.GetGraphResponse
	if err := protojson.Unmarshal(body, &reply); err != nil {
		return 0
	}
	return len(reply.GetGraph().GetNodes())
}

func TestStreamsBehindAClosedConnectionWindowReleaseTheirSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serveLargeGraphs(t, stalledStreams)
		transport := server.transport(t, speakHTTP2)
		transport.HTTP2 = &http.HTTP2Config{
			MaxReceiveBufferPerConnection: slowWindow,
			MaxReceiveBufferPerStream:     wideWindow,
		}
		for range stalledStreams {
			server.stall(t, transport)
		}
		server.Served.checkAfter(t, stalledStreams, connectapi.RequestTimeout+connectapi.SendTimeout)
		server.checkFreeSlot(t)
	})
}

type pipeServer struct {
	Listener *porttest.PipeListener
	Served   timedEvents
	Spoken   spokenVersions
}

type timedEvents struct {
	Name    string
	Times   <-chan time.Time
	Started time.Time
}

func (e timedEvents) next(t *testing.T) time.Duration {
	t.Helper()
	select {
	case at := <-e.Times:
		return at.Sub(e.Started)
	case <-time.After(slowClientPatience):
		t.Fatalf("no more %s within %v", e.Name, slowClientPatience)
	}
	return 0
}

func (e timedEvents) checkAfter(t *testing.T, count int, want time.Duration) {
	t.Helper()
	got := make([]time.Duration, 0, count)
	for range count {
		got = append(got, e.next(t))
	}
	if diff := cmp.Diff(slices.Repeat([]time.Duration{want}, count), got); diff != "" {
		t.Errorf("times of %d %s (-want +got):\n%s", count, e.Name, diff)
	}
}

func serveLargeGraphs(t *testing.T, slots int64) pipeServer {
	t.Helper()
	options := defaultOptions()
	options.MaxConcurrent = slots
	return servePipes(t, &largeThenSmallReader{
		Large:      topologytest.WorstSnapshot(telemetrytest.WorstService, slowClientNodes, 0),
		LargeCalls: slots,
		Small:      smallSnapshot(),
	}, options)
}

func servePipes(t *testing.T, graphs reader, options *connectapi.Options) pipeServer {
	t.Helper()
	served := make(chan time.Time, pipeRequests)
	mux := newMux(t, graphs, options)
	mux.Handle(connectapi.HealthPath, connectapi.Health(readyFlag(true)))
	mux.Handle(connectapi.ReadyPath, connectapi.Health(readyFlag(false)))
	spoken := newSpokenVersions()
	server := connectapi.NewServer(signalServed(spoken.heardBy(mux), served), options)
	listener := porttest.NewPipeListener()
	ended := make(chan error, 1)
	go func() {
		ended <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), slowClientPatience)
		defer cancel()
		if err := errors.Join(server.Shutdown(ctx), server.Close()); err != nil {
			t.Errorf("stop the server: %v", err)
		}
		if err := <-ended; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve ended with %v, want %v", err, http.ErrServerClosed)
		}
	})
	return pipeServer{
		Listener: listener,
		Served: timedEvents{
			Name:    "served requests",
			Times:   served,
			Started: time.Now(),
		},
		Spoken: spoken,
	}
}

func (s pipeServer) transport(t *testing.T, speak func(*http.Protocols)) *http.Transport {
	t.Helper()
	protocols := new(http.Protocols)
	speak(protocols)
	transport := &http.Transport{
		Protocols: protocols,
		HTTP2: &http.HTTP2Config{
			MaxReceiveBufferPerStream: slowWindow,
		},
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return s.Listener.Connect(ctx)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func (s pipeServer) stall(t *testing.T, transport *http.Transport) io.Reader {
	t.Helper()
	response, err := transport.RoundTrip(largeGraphRequest(t))
	if err != nil {
		t.Fatalf("the slow client got no response headers: %v", err)
	}
	t.Cleanup(func() {
		closeBody(t, response)
	})
	return response.Body
}

func largeGraphRequest(t *testing.T) *http.Request {
	t.Helper()
	request := graphRequest(t, strings.NewReader("{}"))
	request.Header.Set("Accept-Encoding", "identity")
	return request
}

func graphRequest(t *testing.T, body io.Reader) *http.Request {
	t.Helper()
	request := newPost(t, pipeURL+faultlinev1connect.GraphServiceGetGraphProcedure, body)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Connect-Protocol-Version", "1")
	return request
}

func (s pipeServer) checkFreeSlot(t *testing.T) {
	t.Helper()
	fresh := &http.Client{
		Transport: s.transport(t, speakHTTP1),
	}
	graphs := faultlinev1connect.NewGraphServiceClient(fresh, pipeURL, connect.WithProtoJSON())
	if _, err := getGraph(t.Context(), graphs); err != nil {
		t.Errorf("GetGraph after the slow client timed out: %v", err)
	}
}

func TestSlowRequestBodyReleasesTheSlot(t *testing.T) {
	for major, speak := range httpVersions() {
		t.Run(fmt.Sprintf("http%d", major), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				options := defaultOptions()
				options.MaxConcurrent = 1
				server := servePipes(t, &staticReader{
					Snapshot: smallSnapshot(),
				}, options)
				postInBackground(t, server.transport(t, speak), heldBackRequest(t))
				server.Served.checkAfter(t, 1, 5*time.Second)
				server.Spoken.check(t, major)
				server.checkFreeSlot(t)
			})
		})
	}
}

func heldBackRequest(t *testing.T) *http.Request {
	t.Helper()
	body, writer := io.Pipe()
	t.Cleanup(func() {
		if err := writer.Close(); err != nil {
			t.Logf("close body writer: %v", err)
		}
	})
	return graphRequest(t, body)
}

type ending struct {
	Name    string
	Stage   limit.Stage
	Graphs  func() reader
	Request func(t *testing.T) *http.Request
}

func endings() []ending {
	large := func() reader {
		return &staticReader{
			Snapshot: topologytest.WorstSnapshot(telemetrytest.WorstService, slowClientNodes, 0),
		}
	}
	return []ending{
		{
			Name:    "the body does not arrive",
			Stage:   limit.StageBody,
			Graphs:  large,
			Request: heldBackRequest,
		},
		{
			Name:  "the graph is not there in the time of the client",
			Stage: limit.StageGraph,
			Graphs: func() reader {
				return &blockingReader{
					Entered: make(chan struct{}, 1),
				}
			},
			Request: func(t *testing.T) *http.Request {
				t.Helper()
				request := largeGraphRequest(t)
				request.Header.Set("Connect-Timeout-Ms", clientTimeoutMs)
				return request
			},
		},
		{
			Name:    "the answer is not read",
			Stage:   limit.StageAnswer,
			Graphs:  large,
			Request: largeGraphRequest,
		},
	}
}

func (e *ending) stats(t *testing.T, speak func(*http.Protocols), leaves bool) limit.Stats {
	t.Helper()
	options := defaultOptions()
	options.Unserved = apiunittest.Unserved(t, options.Logger)
	server := servePipes(t, e.Graphs(), options)
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	postInBackground(t, server.transport(t, speak), e.Request(t).WithContext(ctx))
	if leaves {
		synctest.Wait()
		leave()
	}
	server.Served.next(t)
	return options.Unserved.Stats()
}

func TestAMissedDeadlineIsCountedWhereTheRequestEnded(t *testing.T) {
	for _, tt := range endings() {
		for major, speak := range httpVersions() {
			t.Run(fmt.Sprintf("%s over http%d", tt.Name, major), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					want := limit.Stats{}
					want.DeadlineExceeded[tt.Stage] = 1
					if diff := cmp.Diff(want, tt.stats(t, speak, false)); diff != "" {
						t.Errorf("counters (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func TestAClientThatWentAwayMissesNoDeadline(t *testing.T) {
	for _, tt := range endings() {
		for major, speak := range httpVersions() {
			t.Run(fmt.Sprintf("%s over http%d", tt.Name, major), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					if diff := cmp.Diff(limit.Stats{}, tt.stats(t, speak, true)); diff != "" {
						t.Errorf("counters (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func bodyWithoutDeadlineLine(suppressed float64) map[string]any {
	return map[string]any{
		"level":               logtest.LevelWarn,
		"procedure":           faultlinev1connect.GraphServiceGetGraphProcedure,
		"error":               http.ErrNotSupported.Error(),
		"suppressed_requests": suppressed,
	}
}

func TestABodyWithoutADeadlineIsReportedOncePerInterval(t *testing.T) {
	logs := &logtest.Buffer{}
	manual := clocktest.NewManual(telemetrytest.Epoch())
	options := connectapi.DefaultOptions(logtest.Logger(logs))
	options.Clock = manual
	mux := newMux(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, &options)
	for _, wait := range []time.Duration{0, 0, limit.LogInterval - time.Nanosecond, time.Nanosecond} {
		manual.Advance(wait)
		mux.ServeHTTP(httptest.NewRecorder(), graphRequest(t, strings.NewReader("{}")))
	}
	want := []map[string]any{
		bodyWithoutDeadlineLine(0),
		bodyWithoutDeadlineLine(2),
	}
	got := logtest.Picked(logs.All(t, "api.body_deadline_failed"), "level", "procedure", "error", "suppressed_requests")
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("lines (-want +got):\n%s", diff)
	}
}

func checkAnswered(t *testing.T, graphs reader, speak func(*http.Protocols), contentType, body string) {
	t.Helper()
	server := servePipes(t, graphs, defaultOptions())
	request := graphRequest(t, strings.NewReader(body))
	request.Header.Set("Content-Type", contentType)
	response, err := server.transport(t, speak).RoundTrip(request)
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	defer closeBody(t, response)
	if diff := cmp.Diff(http.StatusOK, response.StatusCode); diff != "" {
		t.Errorf("status of a slow answer (-want +got):\n%s", diff)
	}
}

func TestASlowAnswerOutlivesTheTimeOfTheBody(t *testing.T) {
	bodies := map[string]string{
		"application/proto": "",
		"application/json":  "{}",
	}
	for contentType, body := range bodies {
		for major, speak := range httpVersions() {
			t.Run(fmt.Sprintf("%s over http%d", contentType, major), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					graphs := &blockingReader{
						Snapshot: smallSnapshot(),
						Entered:  make(chan struct{}, 1),
						Release:  make(chan struct{}),
					}
					time.AfterFunc(2*connectapi.GraphBodyTimeout, func() {
						close(graphs.Release)
					})
					checkAnswered(t, graphs, speak, contentType, body)
				})
			})
		}
	}
}

func postInBackground(t *testing.T, transport *http.Transport, request *http.Request) {
	t.Helper()
	finished := make(chan struct{})
	t.Cleanup(func() {
		if err := request.Body.Close(); err != nil {
			t.Errorf("close the request body: %v", err)
		}
		<-finished
	})
	go func() {
		defer close(finished)
		response, err := transport.RoundTrip(request)
		<-t.Context().Done()
		if err == nil {
			closeBody(t, response)
		}
	}()
}

func signalServed(next http.Handler, served chan<- time.Time) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		next.ServeHTTP(response, request)
		served <- time.Now()
	})
}

func newPost(t *testing.T, url string, body io.Reader) *http.Request {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, body)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	return request
}

func closeBody(t *testing.T, response *http.Response) {
	t.Helper()
	if err := response.Body.Close(); err != nil {
		t.Logf("close body: %v", err)
	}
}

func TestReflectionStreamsAreLimited(t *testing.T) {
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions())
	reflection := grpcreflect.NewClient(server.Client(), server.URL, connect.WithGRPC())
	streams := make([]*grpcreflect.ClientStream, 0, connectapi.MaxConcurrentReflection)
	defer func() {
		closeStreams(t, streams)
	}()
	for range connectapi.MaxConcurrentReflection {
		stream := reflection.NewStream(t.Context())
		streams = append(streams, stream)
		if _, err := stream.ListServices(); err != nil {
			t.Fatalf("ListServices within the limit: %v", err)
		}
	}
	rejected := reflection.NewStream(t.Context())
	streams = append(streams, rejected)
	_, err := rejected.ListServices()
	checkRetryable(t, err)
}

func TestReflectionStreamsReleaseTheirSlotsAfterTheReadTimeout(t *testing.T) {
	tests := []struct {
		name string
		args bool
		want int
	}{
		{
			name: "silent",
			want: 1,
		},
		{
			name: "active",
			args: true,
			want: 5,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := servePipes(t, &staticReader{
					Snapshot: smallSnapshot(),
				}, defaultOptions())
				reflection := grpcreflect.NewClient(&http.Client{
					Transport: server.transport(t, speakHTTP2),
				}, pipeURL, connect.WithGRPC())
				streams := make([]*grpcreflect.ClientStream, 0, connectapi.MaxConcurrentReflection)
				defer func() {
					closeStreams(t, streams)
				}()
				for range connectapi.MaxConcurrentReflection {
					streams = append(streams, reflection.NewStream(t.Context()))
				}
				answers := make([]int, len(streams))
				waittest.EventuallyEvery(t, "the last question", slowClientPatience, askEvery, func() bool {
					return !askEach(t, streams, answers) || !tt.args
				})
				if diff := cmp.Diff(slices.Repeat([]int{tt.want}, len(streams)), answers); diff != "" {
					t.Errorf("answers per stream, one question every %v (-want +got):\n%s", askEvery, diff)
				}
				server.Served.checkAfter(t, connectapi.MaxConcurrentReflection, connectapi.ReadTimeout)
				fresh := reflection.NewStream(t.Context())
				defer closeStreams(t, []*grpcreflect.ClientStream{fresh})
				if _, err := fresh.ListServices(); err != nil {
					t.Errorf("ListServices after the streams timed out: %v", err)
				}
			})
		})
	}
}

func askEach(t *testing.T, streams []*grpcreflect.ClientStream, answers []int) bool {
	t.Helper()
	answered := false
	for index, stream := range streams {
		if _, err := stream.ListServices(); err != nil {
			t.Logf("reflection stream %d after %d answers: %v", index, answers[index], err)
			continue
		}
		answers[index]++
		answered = true
	}
	return answered
}

func TestEveryGraphServiceMethodIsLimited(t *testing.T) {
	options := defaultOptions()
	options.MaxConcurrent = 0
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, options)
	methods := faultlinev1.File_faultline_v1_graph_proto.Services().ByName("GraphService").Methods()
	for i := range methods.Len() {
		method := methods.Get(i)
		t.Run(string(method.Name()), func(t *testing.T) {
			procedure := "/" + string(method.Parent().FullName()) + "/" + string(method.Name())
			reply := postConnectJSON(t, server, procedure, "{}")
			if !strings.Contains(reply, `"code":"resource_exhausted"`) {
				t.Errorf("%s answered %s without passing the limiter", procedure, reply)
			}
		})
	}
}

func postConnectJSON(t *testing.T, server *httptest.Server, procedure, body string) string {
	t.Helper()
	request := newPost(t, server.URL+procedure, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Connect-Protocol-Version", "1")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer closeBody(t, response)
	reply, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	return string(reply)
}

func closeStreams(t *testing.T, streams []*grpcreflect.ClientStream) {
	t.Helper()
	for _, stream := range streams {
		if _, err := stream.Close(); err != nil {
			t.Logf("close reflection stream: %v", err)
		}
	}
}

func TestReflectionListsGraphService(t *testing.T) {
	server := startGraphServer(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions())
	stream := grpcreflect.NewClient(server.Client(), server.URL, connect.WithGRPC()).NewStream(t.Context())
	services, err := stream.ListServices()
	if err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	if _, err := stream.Close(); err != nil {
		t.Errorf("close reflection stream: %v", err)
	}
	want := protoreflect.FullName(faultlinev1connect.GraphServiceName)
	found := false
	for _, service := range services {
		found = found || service == want
	}
	if !found {
		t.Errorf("reflection services %v do not include %s", services, want)
	}
}

func TestAGraphOfTheLongestStringsFitsTheResponseModel(t *testing.T) {
	checkWorstGraph(t, smallGraphNodes, smallGraphEdges)
}

func checkWorstGraph(t *testing.T, nodes, edges int) {
	t.Helper()
	options := defaultOptions()
	options.ResponseBudget = graphservice.ResponseWeight(nodes, edges)
	server := startGraphServer(t, &staticReader{
		Snapshot: topologytest.WorstSnapshot(telemetrytest.WorstService, nodes, edges),
	}, options)
	want := graphSize{
		Nodes: nodes,
		Edges: edges,
	}
	protocols := map[string]connect.ClientOption{
		"proto": connect.WithGRPC(),
		"json":  connect.WithProtoJSON(),
	}
	for name, protocol := range protocols {
		t.Run(name, func(t *testing.T) {
			meter := &wireMeter{
				Next: server.Client().Transport,
			}
			graphs := faultlinev1connect.NewGraphServiceClient(&http.Client{
				Transport: meter,
			}, server.URL, uncompressed(protocol)...)
			got, err := getGraph(t.Context(), graphs)
			if err != nil {
				t.Fatalf("GetGraph of %d nodes and %d edges: %v", nodes, edges, err)
			}
			if diff := cmp.Diff(want, sizeOf(got)); diff != "" {
				t.Errorf("graph size (-want +got):\n%s", diff)
			}
			checkWireSize(t, meter.Received, got)
		})
	}
}

type graphSize struct {
	Nodes int
	Edges int
}

func sizeOf(got *faultlinev1.Graph) graphSize {
	return graphSize{
		Nodes: len(got.GetNodes()),
		Edges: len(got.GetEdges()),
	}
}

type wireMeter struct {
	Next     http.RoundTripper
	Received int64
}

func (m *wireMeter) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := m.Next.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	response.Body = &meteredBody{
		ReadCloser: response.Body,
		Meter:      m,
	}
	return response, nil
}

type meteredBody struct {
	io.ReadCloser
	Meter *wireMeter
}

func (b *meteredBody) Read(buffer []byte) (int, error) {
	count, err := b.ReadCloser.Read(buffer)
	b.Meter.Received += int64(count)
	return count, err
}

func checkWireSize(t *testing.T, received int64, got *faultlinev1.Graph) {
	t.Helper()
	model := graphservice.ResponseBytes(len(got.GetNodes()), len(got.GetEdges()))
	t.Logf("received %d B, model %d B", received, model)
	if smallest := int64(proto.Size(got)); received < smallest {
		t.Errorf("received %d B, less than the %d B of the graph: the meter missed bytes", received, smallest)
	}
	if received > model {
		t.Errorf("worst-case response %d B above the response model %d B", received, model)
	}
}
