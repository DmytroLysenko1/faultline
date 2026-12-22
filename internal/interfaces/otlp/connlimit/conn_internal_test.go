package connlimit

import (
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const comparedRounds = 100

type addressedConn struct {
	net.Conn
}

func (addressedConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{}
}

type unlimitedListener struct {
	net.Listener
}

func (unlimitedListener) Accept() (net.Conn, error) {
	return addressedConn{}, nil
}

func TestAJustServedConnectionIsNeverRankedBeforeALongerIdleOne(t *testing.T) {
	manual := clocktest.NewManual(time.Unix(0, 0))
	listener, err := NewListener(unlimitedListener{}, Limits{
		MaxConnections:     2,
		ActiveWindow:       time.Minute,
		RefusalLogInterval: time.Minute,
	}, manual, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}
	idle, busy := acceptTracked(t, listener), acceptTracked(t, listener)
	wrong := 0
	for range comparedRounds {
		manual.Advance(time.Second)
		serveOn(listener, idle).Served()
		manual.Advance(time.Second)
		wrong += wrongOrdersWhileServed(serveOn(listener, busy), busy, idle)
	}
	if wrong != 0 {
		t.Errorf("a just served connection yielded before a longer idle one %d times, want 0", wrong)
	}
}

func acceptTracked(t *testing.T, listener *Listener) *trackedConn {
	t.Helper()
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	conn, ours := listener.tracked(accepted.RemoteAddr())
	if !ours {
		t.Fatal("the accepted connection is not tracked")
	}
	return conn
}

func serveOn(listener *Listener, conn *trackedConn) Visit {
	visit := listener.Serving(conn.RemoteAddr())
	listener.Authenticated(conn.RemoteAddr(), "A")
	return visit
}

func wrongOrdersWhileServed(visit Visit, busy, idle *trackedConn) int {
	var served atomic.Bool
	go func() {
		visit.Served()
		served.Store(true)
	}()
	wrong := 0
	for ended := false; !ended; {
		ended = served.Load()
		if yieldsFirst(busy, idle) {
			wrong++
		}
	}
	return wrong
}
