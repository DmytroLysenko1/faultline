package connlimit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/throttle"
)

const (
	eventRefused     = "otlp.connections.refused"
	eventCloseFailed = "otlp.connections.close_failed"

	MinConnections = 1

	retainedPerConnection = 2
)

var ErrInvalidLimits = errors.New("invalid connection limits")

type clock interface {
	Now() time.Time
}

type refusalReason string

const (
	notRefused        refusalReason = ""
	refusedNoVictim   refusalReason = "no_victim"
	refusedUnreleased refusalReason = "unreleased"
)

type admittance struct {
	tracked *trackedConn
	evicted *trackedConn
	refused refusalReason
	open    int
	severed bool
}

type Limits struct {
	MaxConnections     int
	ActiveWindow       time.Duration
	RefusalLogInterval time.Duration
}

func (l Limits) validate() error {
	if l.MaxConnections < MinConnections || l.ActiveWindow <= 0 || l.RefusalLogInterval <= 0 {
		return fmt.Errorf("max connections %d, active window %s, refusal log interval %s: %w",
			l.MaxConnections, l.ActiveWindow, l.RefusalLogInterval, ErrInvalidLimits)
	}
	return nil
}

func (l Limits) RetainedConnections() int {
	return retainedPerConnection * l.MaxConnections
}

type Stats struct {
	Open                   int
	Accepted               uint64
	EvictedUnauthenticated uint64
	EvictedLapsed          uint64
	EvictedOverShare       uint64
	Refused                uint64
	RefusedUnreleased      uint64
	Unreleased             int
}

type Visit struct {
	conn *trackedConn
}

func (v Visit) Served() {
	if v.conn != nil {
		v.conn.served()
	}
}

type Listener struct {
	Inner      net.Listener
	Limits     Limits
	Clock      clock
	Logger     *slog.Logger
	epoch      time.Time
	refusals   *throttle.Throttle
	lock       sync.Mutex
	conns      map[*trackedConn]struct{}
	unreleased map[*trackedConn]struct{}
	stats      Stats
	severed    bool
}

func NewListener(
	inner net.Listener,
	limits Limits,
	clock clock,
	logger *slog.Logger,
) (*Listener, error) {
	if inner == nil || clock == nil || logger == nil {
		return nil, fmt.Errorf("listener, clock or logger missing: %w", ErrInvalidLimits)
	}
	if err := limits.validate(); err != nil {
		return nil, err
	}
	return &Listener{
		Inner:      inner,
		Limits:     limits,
		Clock:      clock,
		Logger:     logger,
		epoch:      clock.Now(),
		refusals:   throttle.New(limits.RefusalLogInterval, clock),
		conns:      map[*trackedConn]struct{}{},
		unreleased: map[*trackedConn]struct{}{},
	}, nil
}

func (l *Listener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Inner.Accept()
		if err != nil {
			return nil, err
		}
		if tracked, admitted := l.admit(conn); admitted {
			return tracked, nil
		}
	}
}

func (l *Listener) Close() error {
	return l.Inner.Close()
}

func (l *Listener) Sever() {
	for _, conn := range l.markSevered() {
		l.closeLogged(conn.Conn)
	}
}

func (l *Listener) markSevered() []*trackedConn {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.severed = true
	return slices.Collect(maps.Keys(l.conns))
}

func (l *Listener) Addr() net.Addr {
	return l.Inner.Addr()
}

func (l *Listener) Authenticated(remote net.Addr, id credential.ID) Visit {
	conn, ours := l.tracked(remote)
	if !ours {
		return Visit{}
	}
	l.lock.Lock()
	defer l.lock.Unlock()
	conn.mark(id)
	return Visit{
		conn: conn,
	}
}

func (l *Listener) tracked(remote net.Addr) (*trackedConn, bool) {
	addr, tracked := remote.(trackedAddr)
	if !tracked || addr.conn.owner != l {
		return nil, false
	}
	return addr.conn, true
}

func (l *Listener) sinceEpoch() time.Duration {
	return l.Clock.Now().Sub(l.epoch)
}

func (l *Listener) Stats() Stats {
	l.lock.Lock()
	defer l.lock.Unlock()
	stats := l.stats
	stats.Open = len(l.conns)
	stats.Unreleased = len(l.unreleased)
	return stats
}

func (l *Listener) admit(conn net.Conn) (*trackedConn, bool) {
	admitted := l.register(conn)
	if admitted.refused != notRefused {
		peer := conn.RemoteAddr().String()
		l.closeLogged(conn)
		l.warnRefused(peer, admitted)
		return nil, false
	}
	if admitted.evicted != nil {
		l.closeLogged(admitted.evicted.Conn)
	}
	if admitted.severed {
		l.closeLogged(conn)
	}
	return admitted.tracked, true
}

func (l *Listener) register(conn net.Conn) admittance {
	l.lock.Lock()
	defer l.lock.Unlock()
	evicted, refused := l.makeRoom(l.sinceEpoch())
	if refused != notRefused {
		l.countRefusal(refused)
		return admittance{
			refused: refused,
			open:    len(l.conns),
		}
	}
	return admittance{
		tracked: l.track(conn),
		evicted: evicted,
		open:    len(l.conns),
		severed: l.severed,
	}
}

func (l *Listener) makeRoom(sinceEpoch time.Duration) (*trackedConn, refusalReason) {
	if len(l.conns) < l.Limits.MaxConnections {
		return nil, notRefused
	}
	if len(l.conns)+len(l.unreleased) >= l.Limits.RetainedConnections() {
		return nil, refusedUnreleased
	}
	evicted := l.victim(sinceEpoch)
	if evicted == nil {
		return nil, refusedNoVictim
	}
	delete(l.conns, evicted)
	l.unreleased[evicted] = struct{}{}
	return evicted, notRefused
}

func (l *Listener) countRefusal(reason refusalReason) {
	if reason == refusedUnreleased {
		l.stats.RefusedUnreleased++
		return
	}
	l.stats.Refused++
}

func (l *Listener) track(conn net.Conn) *trackedConn {
	l.stats.Accepted++
	tracked := &trackedConn{
		Conn:  conn,
		owner: l,
		order: l.stats.Accepted,
	}
	tracked.addr = trackedAddr{
		Addr: conn.RemoteAddr(),
		conn: tracked,
	}
	l.conns[tracked] = struct{}{}
	return tracked
}

func (l *Listener) forget(conn *trackedConn) {
	l.lock.Lock()
	defer l.lock.Unlock()
	delete(l.conns, conn)
	delete(l.unreleased, conn)
}

func (l *Listener) warnRefused(peer string, refusal admittance) {
	suppressed, admitted := l.refusals.Admit(0)
	if !admitted {
		return
	}
	l.Logger.LogAttrs(context.Background(), slog.LevelWarn, eventRefused,
		slog.String("reason", string(refusal.refused)),
		slog.String("peer", peer),
		slog.Int("open", refusal.open),
		slog.Int("max_connections", l.Limits.MaxConnections),
		slog.Int64("suppressed_connections", suppressed.Events),
	)
}

func (l *Listener) closeLogged(conn net.Conn) {
	if err := conn.Close(); err != nil {
		l.Logger.LogAttrs(context.Background(), slog.LevelDebug, eventCloseFailed,
			slog.String("peer", conn.RemoteAddr().String()),
			slog.Any("error", err),
		)
	}
}
