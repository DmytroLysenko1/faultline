package otlp_test

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	exportMethod = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	bufferBytes  = 256 << 10
)

var errNotRaw = errors.New("raw codec carries only *rawMessage")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type harness struct {
	Client ptraceotlp.GRPCClient
	Conn   *grpc.ClientConn
	Logs   *logtest.Buffer
	Clock  *clocktest.Manual
	Tap    *otlp.Tap
	Gate   *admission.Admission
}

type setup struct {
	acceptor      otlptest.AcceptorFunc
	authenticator otlptest.AuthenticatorFunc
	gate          *admission.Admission
	holdLimit     time.Duration
	credentials   []grpc.DialOption
}

func options(logs *logtest.Buffer, clock *clocktest.Manual) otlp.Options {
	return otlp.DefaultOptions(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})), clock)
}

func defaultGate(t *testing.T) *admission.Admission {
	t.Helper()
	return otlptest.Gate(t, otlp.AdmissionLimits(otlp.MaxRequestsPerSecond))
}

func serveTapped(t *testing.T, listener net.Listener, acceptor otlptest.AcceptorFunc, gate *otlp.Tap, settings otlp.Options) {
	t.Helper()
	serveGuarded(t, acceptor, otlp.Guards{
		Tap:       gate,
		Admission: defaultGate(t),
		GRPC:      unlimited(t, listener),
	}, settings)
}

func unlimited(tb testing.TB, listener net.Listener) *connlimit.Listener {
	tb.Helper()
	return otlptest.Limited(tb, listener, otlp.ConnectionLimits(otlp.MaxMaxConnections), clocktest.NewManual(time.Unix(0, 0)))
}

func serveGuarded(t *testing.T, acceptor otlptest.AcceptorFunc, guards otlp.Guards, settings otlp.Options) {
	t.Helper()
	received, err := otlp.NewIngest(t.Context(), acceptor, guards, settings)
	if err != nil {
		t.Fatalf("NewIngest: %v", err)
	}
	var serving sync.WaitGroup
	if guards.HTTP != nil {
		serving.Go(func() {
			if err := received.ServeHTTP(); err != nil {
				t.Errorf("ServeHTTP: %v", err)
			}
		})
	}
	serving.Go(func() {
		if err := received.ServeGRPC(); err != nil {
			t.Errorf("ServeGRPC: %v", err)
		}
	})
	t.Cleanup(func() {
		if err := received.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		serving.Wait()
	})
}

func start(t *testing.T, acceptor otlptest.AcceptorFunc) harness {
	t.Helper()
	return startGuarded(t, acceptor, otlptest.Admitting(), otlptest.WithTestToken())
}

func startGuarded(
	t *testing.T,
	acceptor otlptest.AcceptorFunc,
	authenticator otlptest.AuthenticatorFunc,
	credentials ...grpc.DialOption,
) harness {
	t.Helper()
	return startWith(t, setup{
		acceptor:      acceptor,
		authenticator: authenticator,
		credentials:   credentials,
	})
}

func startWith(t *testing.T, chosen setup) harness {
	t.Helper()
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	listener := otlptest.ListenInMemory(bufferBytes)
	settings := options(logs, clock)
	settings.SlotHoldLimit = cmp.Or(chosen.holdLimit, settings.SlotHoldLimit)
	gate := cmp.Or(chosen.gate, defaultGate(t))
	guards := otlp.Guards{
		Tap:       otlp.NewTap(chosen.authenticator, settings),
		Admission: gate,
		GRPC:      unlimited(t, listener),
	}
	serveGuarded(t, chosen.acceptor, guards, settings)
	conn := dialWith(t, func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}, chosen.credentials...)
	return harness{
		Client: ptraceotlp.NewGRPCClient(conn),
		Conn:   conn,
		Logs:   logs,
		Clock:  clock,
		Tap:    guards.Tap,
		Gate:   gate,
	}
}

func dial(t *testing.T, dialer func(context.Context, string) (net.Conn, error)) *grpc.ClientConn {
	t.Helper()
	return dialWith(t, dialer, otlptest.WithTestToken())
}

func dialWith(
	t *testing.T,
	dialer func(context.Context, string) (net.Conn, error),
	credentials ...grpc.DialOption,
) *grpc.ClientConn {
	t.Helper()
	settings := append([]grpc.DialOption{
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, credentials...)
	conn, err := grpc.NewClient(otlptest.BufconnAddress, settings...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return conn
}

func returning(result ingest.AcceptResult, err error) otlptest.AcceptorFunc {
	return func(context.Context, ingest.AcceptCommand) (ingest.AcceptResult, error) {
		return result, err
	}
}

func requestOf(spanCount int) ptraceotlp.ExportRequest {
	traces := ptrace.NewTraces()
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	resourceSpans.Resource().Attributes().PutStr("service.name", "checkout")
	spans := resourceSpans.ScopeSpans().AppendEmpty().Spans()
	for index := range spanCount {
		otlptest.AppendNumberedSpan(spans, index)
	}
	return ptraceotlp.NewExportRequestFromTraces(traces)
}

type rawMessage struct {
	Wire []byte
}

type rawCodec struct{}

func (rawCodec) Name() string {
	return "proto"
}

func (rawCodec) Marshal(value any) (mem.BufferSlice, error) {
	message, ok := value.(*rawMessage)
	if !ok {
		return nil, errNotRaw
	}
	return mem.BufferSlice{
		mem.SliceBuffer(message.Wire),
	}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, value any) error {
	message, ok := value.(*rawMessage)
	if !ok {
		return errNotRaw
	}
	message.Wire = data.Materialize()
	return nil
}

func sendRaw(ctx context.Context, conn *grpc.ClientConn, wire []byte) error {
	return conn.Invoke(ctx, exportMethod, &rawMessage{
		Wire: wire,
	}, &rawMessage{}, grpc.ForceCodecV2(rawCodec{}))
}
