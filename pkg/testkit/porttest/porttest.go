package porttest

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	Network       = "tcp"
	PacketNetwork = "udp"
	Loopback      = "127.0.0.1:0"
	LoopbackHost  = "127.0.0.1"
	Refused       = "127.0.0.1:1"
	RefusedOther  = "127.0.0.1:2"
	headerTimeout = 10 * time.Second
)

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

func ListenPacket(tb testing.TB) net.PacketConn {
	tb.Helper()
	var config net.ListenConfig
	socket, err := config.ListenPacket(tb.Context(), PacketNetwork, Loopback)
	if err != nil {
		tb.Fatalf("ListenPacket: %v", err)
	}
	tb.Cleanup(func() {
		if err := socket.Close(); err != nil {
			tb.Errorf("close packet socket %s: %v", socket.LocalAddr(), err)
		}
	})
	return socket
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

func LoopbackAddress() netaddr.ListenAddress {
	return netaddr.ListenAddress{
		Host: LoopbackHost,
		Port: "0",
	}
}

func BusyAddress(tb testing.TB) netaddr.ListenAddress {
	tb.Helper()
	busy, err := netaddr.ParseListen(Listen(tb).Addr().String())
	if err != nil {
		tb.Fatalf("busy address: %v", err)
	}
	return busy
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
