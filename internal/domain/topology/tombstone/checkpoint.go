package tombstone

import (
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

func (s *Set) WriteCheckpoint(w *checkpoint.Writer) {
	w.Count(s.Size)
	for i := range s.Size {
		slot := (s.Head + i) % len(s.Ring)
		s.Ring[slot].write(w, s.Scopes[slot])
	}
}

func (e *Entry) write(w *checkpoint.Writer, scope Scope) {
	w.Fixed(e.Key.TraceID[:])
	w.Fixed(e.Key.ID[:])
	w.Duration(e.Deadline)
	w.Uint(uint64(scope))
}

func Restore(limit int, latest time.Duration, r *checkpoint.Reader) (Set, error) {
	restored, err := New(limit)
	if err != nil {
		return Set{}, err
	}
	size, previous := r.Count(limit), time.Duration(math.MinInt64)
	restored.ScopeByKey = make(map[ids.CallKey]Scope, size)
	restored.Ring, restored.Scopes = make([]Entry, size), make([]Scope, size)
	for range size {
		previous = restored.readEntry(r, previous)
	}
	if previous > latest {
		r.Fail("a tombstone outlives its ttl")
	}
	return restored, nil
}

func (s *Set) readEntry(r *checkpoint.Reader, previous time.Duration) time.Duration {
	var key ids.CallKey
	r.Fixed(key.TraceID[:])
	r.Fixed(key.ID[:])
	deadline := r.Duration()
	scope := Scope(r.Uint8(uint8(CallerOnly)))
	if _, repeated := s.ScopeByKey[key]; repeated || deadline < previous {
		r.Fail("a tombstone is repeated or out of deadline order")
		return previous
	}
	s.put(s.Size, key, scope, deadline)
	return deadline
}
