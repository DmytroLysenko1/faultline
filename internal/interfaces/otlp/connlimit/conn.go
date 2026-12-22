package connlimit

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
)

type trackedAddr struct {
	net.Addr
	conn *trackedConn
}

type trackedConn struct {
	net.Conn
	owner             *Listener
	addr              net.Addr
	order             uint64
	token             credential.ID
	everAuthenticated bool
	state             atomic.Uint64
}

func (c *trackedConn) RemoteAddr() net.Addr {
	return c.addr
}

func (c *trackedConn) Close() error {
	c.owner.forget(c)
	return c.Conn.Close()
}

func (c *trackedConn) mark(id credential.ID) {
	c.token = id
	c.everAuthenticated = true
	c.shield()
}

func (c *trackedConn) shield() {
	for {
		seen := c.current()
		if seen.authenticatedOpen() >= seen.open() || c.replace(seen, seen+shieldedVisit) {
			return
		}
	}
}

func (c *trackedConn) serving() {
	c.state.Add(uint64(openVisit))
}

func (c *trackedConn) served() {
	for {
		seen := c.current()
		if c.replace(seen, c.afterServed(seen)) {
			return
		}
	}
}

func (c *trackedConn) afterServed(seen connState) connState {
	if !seen.shielded() {
		return seen - openVisit
	}
	return seen.withIdleSince(c.owner.sinceEpoch()) - openVisit - shieldedVisit
}

func (c *trackedConn) current() connState {
	return connState(c.state.Load())
}

func (c *trackedConn) replace(seen, next connState) bool {
	return c.state.CompareAndSwap(uint64(seen), uint64(next))
}

func (c *trackedConn) fresh(sinceEpoch, window time.Duration) bool {
	state := c.current()
	return state.shielded() || sinceEpoch < state.idleSince()+window
}

func (c *trackedConn) lapsed(sinceEpoch, window time.Duration) bool {
	return c.everAuthenticated && !c.fresh(sinceEpoch, window)
}

func acceptedEarlier(conn, than *trackedConn) bool {
	return than == nil || conn.order < than.order
}

func idleEarlier(conn, than *trackedConn) bool {
	return than == nil || rankOf(conn).idleEarlier(rankOf(than))
}

func yieldsFirst(conn, than *trackedConn) bool {
	return than == nil || rankOf(conn).yieldsFirst(rankOf(than))
}

type rank struct {
	state connState
	order uint64
}

func rankOf(conn *trackedConn) rank {
	return rank{
		state: conn.current(),
		order: conn.order,
	}
}

func (r rank) idleEarlier(than rank) bool {
	if r.state.idleSince() != than.state.idleSince() {
		return r.state.idleSince() < than.state.idleSince()
	}
	return r.order < than.order
}

func (r rank) yieldsFirst(than rank) bool {
	if r.state.shielded() != than.state.shielded() {
		return than.state.shielded()
	}
	if r.state.shielded() {
		return r.order < than.order
	}
	return r.idleEarlier(than)
}
