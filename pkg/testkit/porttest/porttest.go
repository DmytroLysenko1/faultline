package porttest

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/samber/lo"
)

const (
	Network         = "tcp"
	Loopback        = "127.0.0.1:0"
	LoopbackHost    = "127.0.0.1"
	Refused         = "127.0.0.1:1"
	RefusedOther    = "127.0.0.1:2"
	FirstHandedPort = 20000
	HandedPorts     = 10000
	pickAttempts    = 64
	headerTimeout   = 10 * time.Second
)

func Occupy(t *testing.T) string {
	t.Helper()
	var config net.ListenConfig
	busy, err := config.Listen(t.Context(), Network, Loopback)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() {
		if err := busy.Close(); err != nil {
			t.Errorf("close busy listener: %v", err)
		}
	})
	return busy.Addr().String()
}

func Free(t testing.TB) string {
	t.Helper()
	for range pickAttempts {
		address := net.JoinHostPort(LoopbackHost, strconv.FormatInt(FirstHandedPort+randomOffset(t), 10))
		if listenable(t, address) {
			return address
		}
	}
	t.Fatalf("no free port among %d picks from %d on", pickAttempts, FirstHandedPort)
	return ""
}

func randomOffset(t testing.TB) int64 {
	t.Helper()
	offset, err := rand.Int(rand.Reader, big.NewInt(HandedPorts))
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	return offset.Int64()
}

func listenable(t testing.TB, address string) bool {
	t.Helper()
	var config net.ListenConfig
	probe, err := config.Listen(t.Context(), Network, address)
	if errors.Is(err, syscall.EADDRINUSE) {
		return false
	}
	if err != nil {
		t.Fatalf("Listen %s: %v", address, err)
	}
	if err := probe.Close(); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	return true
}

func FreePort(t testing.TB) int {
	t.Helper()
	return int(netip.MustParseAddrPort(Free(t)).Port())
}

func AssertFree(t *testing.T, address, busy string) {
	t.Helper()
	if address == busy {
		return
	}
	var config net.ListenConfig
	reopened, err := config.Listen(t.Context(), Network, address)
	if err != nil {
		t.Fatalf("address %s still held after a failed start: %v", address, err)
	}
	if err := reopened.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("close reopened: %v", err)
	}
}

type heldListener struct {
	net.Listener
	tb testing.TB
}

func Listen(tb testing.TB) net.Listener {
	tb.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(tb.Context(), Network, Loopback)
	if err != nil {
		tb.Fatalf("Listen: %v", err)
	}
	tb.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			tb.Errorf("close listener %s: %v", listener.Addr(), err)
		}
	})
	return &heldListener{
		Listener: listener,
		tb:       tb,
	}
}

func (h *heldListener) Close() error {
	if h.tb.Context().Err() == nil {
		h.tb.Errorf("listener %s closed before the test ended: the kernel may hand its port to another test", h.Addr())
	}
	return h.Listener.Close()
}

func UnstartedServer(tb testing.TB, handler http.Handler) *httptest.Server {
	tb.Helper()
	server := &httptest.Server{
		Listener: Listen(tb),
		Config: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: headerTimeout,
		},
	}
	tb.Cleanup(server.Close)
	return server
}

type Listens struct {
	mu    sync.Mutex
	open  []*countedListener
	count int
}

type countedListener struct {
	net.Listener
	forget func(*countedListener)
}

func (c *countedListener) Close() error {
	c.forget(c)
	return c.Listener.Close()
}

func (l *Listens) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.count++
	var config net.ListenConfig
	listener, err := config.Listen(ctx, network, address)
	if err != nil {
		return nil, err
	}
	counted := &countedListener{
		Listener: listener,
		forget:   l.forget,
	}
	l.open = append(l.open, counted)
	return counted, nil
}

func (l *Listens) forget(closed *countedListener) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open = lo.Without(l.open, closed)
}

func (l *Listens) Open() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return lo.Map(l.open, func(listener *countedListener, _ int) string {
		return listener.Addr().String()
	})
}

func (l *Listens) Count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}
