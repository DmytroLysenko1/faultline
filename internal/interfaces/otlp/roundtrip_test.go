package otlp_test

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	serverWriteDelay   = 500 * time.Millisecond
	honestExports      = otlp.MaxConcurrentStreams
	honestBodySlack    = 4 << 10
	honestPadKey       = "pad"
	honestPadLetter    = "p"
	honestRoundTrips   = 4
	honestCallTimeout  = 30 * time.Second
	delayedWriteQueue  = 1 << 12
	honestWarmUpCalls  = 1
	honestExpectedCode = codes.OK
)

type delayedWrite struct {
	due  time.Time
	data []byte
}

type delayedConn struct {
	net.Conn
	delay  time.Duration
	writes chan delayedWrite
	closed chan struct{}
	once   sync.Once
}

func (c *delayedConn) Write(data []byte) (int, error) {
	pending := delayedWrite{
		due:  time.Now().Add(c.delay),
		data: bytes.Clone(data),
	}
	select {
	case c.writes <- pending:
		return len(data), nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *delayedConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
	})
	return c.Conn.Close()
}

func (c *delayedConn) pump() {
	for {
		select {
		case <-c.closed:
			return
		case pending := <-c.writes:
			if !c.waitUntil(pending.due) {
				return
			}
			if _, err := c.Conn.Write(pending.data); err != nil {
				return
			}
		}
	}
}

func (c *delayedConn) waitUntil(due time.Time) bool {
	timer := time.NewTimer(time.Until(due))
	defer timer.Stop()
	select {
	case <-c.closed:
		return false
	case <-timer.C:
		return true
	}
}

type delayedListener struct {
	net.Listener
	delay time.Duration
	pumps *sync.WaitGroup
}

func (l delayedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	delayed := &delayedConn{
		Conn:   conn,
		delay:  l.delay,
		writes: make(chan delayedWrite, delayedWriteQueue),
		closed: make(chan struct{}),
	}
	l.pumps.Go(delayed.pump)
	return delayed, nil
}

func honestBody(t *testing.T) []byte {
	t.Helper()
	traces := ptrace.NewTraces()
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	padding := strings.Repeat(honestPadLetter, otlp.MaxRecvMsgBytes-honestBodySlack)
	resourceSpans.Resource().Attributes().PutStr(honestPadKey, padding)
	otlptest.AppendNumberedSpan(resourceSpans.ScopeSpans().AppendEmpty().Spans(), 0)
	wire := otlptest.Encode(t, traces)
	if len(wire) > otlp.MaxRecvMsgBytes {
		t.Fatalf("the honest body is %d B, over the %d B message limit", len(wire), otlp.MaxRecvMsgBytes)
	}
	return wire
}

func startDelayed(t *testing.T, acceptor acceptorFunc, delay time.Duration) *grpc.ClientConn {
	t.Helper()
	inner, err := new(net.ListenConfig).Listen(t.Context(), porttest.Network, porttest.Loopback)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var pumps sync.WaitGroup
	t.Cleanup(pumps.Wait)
	listener := delayedListener{
		Listener: inner,
		delay:    delay,
		pumps:    &pumps,
	}
	settings := options(&logtest.Buffer{}, clocktest.NewManual(time.Time{}))
	serveTapped(t, listener, acceptor, otlp.NewTap(otlptest.Admitting(), settings), settings)
	conn, err := grpc.NewClient("passthrough:///"+inner.Addr().String(),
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
	return conn
}

func TestAnHonestBodyOverARoundTripIsNotCut(t *testing.T) {
	wire := honestBody(t)
	baseline := honestExportsTook(t, wire, 0)
	delayed := honestExportsTook(t, wire, serverWriteDelay)
	roundTrips := float64(delayed-baseline) / float64(serverWriteDelay)
	if roundTrips > honestRoundTrips {
		t.Errorf("%d honest %d B exports on one connection: %s with server writes %s late, %s without, "+
			"%.1f round trips, want at most %d",
			honestExports, len(wire), delayed, serverWriteDelay, baseline, roundTrips, honestRoundTrips)
	}
	t.Logf("%d × %d B exports: %s with server writes %s late, %s without, %.1f round trips",
		honestExports, len(wire), delayed, serverWriteDelay, baseline, roundTrips)
}

func honestExportsTook(t *testing.T, wire []byte, delay time.Duration) time.Duration {
	t.Helper()
	type outcome struct {
		Codes         map[codes.Code]int
		AcceptorCalls int64
	}
	acceptor := &countingAcceptor{}
	conn := startDelayed(t, acceptor.accept, delay)
	if err := exportWithinOn(t.Context(), conn, connectDeadline); err != nil {
		t.Fatalf("the warm-up export: %v", err)
	}
	answers := make([]codes.Code, honestExports)
	began := time.Now()
	var exports sync.WaitGroup
	for index := range honestExports {
		exports.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), honestCallTimeout)
			defer cancel()
			answers[index] = status.Code(sendRaw(ctx, conn, wire))
		})
	}
	exports.Wait()
	took := time.Since(began)
	got := outcome{
		Codes:         map[codes.Code]int{},
		AcceptorCalls: acceptor.calls.Load() - honestWarmUpCalls,
	}
	for _, code := range answers {
		got.Codes[code]++
	}
	want := outcome{
		Codes: map[codes.Code]int{
			honestExpectedCode: honestExports,
		},
		AcceptorCalls: honestExports,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("%d honest %d B exports on one connection, server writes %s late (-want +got):\n%s",
			honestExports, len(wire), delay, diff)
	}
	return took
}
