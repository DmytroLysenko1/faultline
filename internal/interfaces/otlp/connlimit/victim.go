package connlimit

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
)

type tokenLoad struct {
	fresh    int
	first    uint64
	yielding *trackedConn
}

func (l *Listener) victim(sinceEpoch time.Duration) *trackedConn {
	if victim := l.unauthenticatedVictim(); victim != nil {
		l.stats.EvictedUnauthenticated++
		return victim
	}
	if victim := l.lapsedVictim(sinceEpoch); victim != nil {
		l.stats.EvictedLapsed++
		return victim
	}
	victim := l.overShareVictim(sinceEpoch)
	if victim != nil {
		l.stats.EvictedOverShare++
	}
	return victim
}

func (l *Listener) unauthenticatedVictim() *trackedConn {
	var oldest *trackedConn
	for conn := range l.conns {
		if !conn.everAuthenticated && acceptedEarlier(conn, oldest) {
			oldest = conn
		}
	}
	return oldest
}

func (l *Listener) lapsedVictim(sinceEpoch time.Duration) *trackedConn {
	var oldest *trackedConn
	for conn := range l.conns {
		if conn.lapsed(sinceEpoch, l.Limits.ActiveWindow) && idleEarlier(conn, oldest) {
			oldest = conn
		}
	}
	return oldest
}

func (l *Listener) overShareVictim(sinceEpoch time.Duration) *trackedConn {
	loads := l.freshLoads(sinceEpoch)
	heaviest := heaviestToken(loads)
	if heaviest == nil || heaviest.fresh <= connShare(l.Limits.MaxConnections, len(loads)) {
		return nil
	}
	return heaviest.yielding
}

func (l *Listener) freshLoads(sinceEpoch time.Duration) map[credential.ID]*tokenLoad {
	loads := map[credential.ID]*tokenLoad{}
	for conn := range l.conns {
		if !conn.fresh(sinceEpoch, l.Limits.ActiveWindow) {
			continue
		}
		load, seen := loads[conn.token]
		if !seen {
			load = &tokenLoad{
				first: conn.order,
			}
			loads[conn.token] = load
		}
		load.add(conn)
	}
	return loads
}

func (t *tokenLoad) add(conn *trackedConn) {
	t.fresh++
	t.first = min(t.first, conn.order)
	if yieldsFirst(conn, t.yielding) {
		t.yielding = conn
	}
}

func (t *tokenLoad) yieldsBefore(other *tokenLoad) bool {
	if t.fresh != other.fresh {
		return t.fresh > other.fresh
	}
	return t.first > other.first
}

func heaviestToken(loads map[credential.ID]*tokenLoad) *tokenLoad {
	var heaviest *tokenLoad
	for _, load := range loads {
		if heaviest == nil || load.yieldsBefore(heaviest) {
			heaviest = load
		}
	}
	return heaviest
}

func connShare(maxConnections, tokens int) int {
	return max(1, maxConnections/(tokens+1))
}
