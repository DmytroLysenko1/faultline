package tombstone

import (
	"errors"
	"fmt"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	minCapacity  = 16
	growthFactor = 2
)

var ErrInvalidLimit = errors.New("invalid tombstone limit")

const (
	FieldMaxTombstones fielderr.Name = "tombstone.MaxTombstones"

	MaxServedTombstones = 5_000_000
)

type Scope uint8

const (
	BothSides  Scope = 0
	CallerOnly Scope = 1
)

func (s Scope) Suppresses(side role.Role) bool {
	return s == BothSides || side == role.Caller
}

type Entry struct {
	Key      ids.CallKey
	Deadline time.Duration
}

type Set struct {
	ScopeByKey map[ids.CallKey]Scope
	Ring       []Entry
	Scopes     []Scope
	Head       int
	Size       int
	Limit      int
}

func ValidateLimit(limit int) error {
	if limit > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldMaxTombstones,
		Err:   fmt.Errorf("%d %w", limit, fielderr.ErrNotPositive),
	}
}

func New(limit int) (Set, error) {
	if err := ValidateLimit(limit); err != nil {
		return Set{}, fmt.Errorf("%w: %w", ErrInvalidLimit, err)
	}
	return Set{
		ScopeByKey: make(map[ids.CallKey]Scope),
		Limit:      limit,
	}, nil
}

func (s *Set) Suppresses(key ids.CallKey, side role.Role) bool {
	scope, found := s.ScopeByKey[key]
	if !found {
		return false
	}
	return scope.Suppresses(side)
}

func (s *Set) Add(key ids.CallKey, scope Scope, deadline time.Duration) (evicted bool) {
	if _, found := s.ScopeByKey[key]; found {
		return false
	}
	if s.Size == s.Limit {
		s.removeOldest()
		evicted = true
	}
	s.grow()
	s.put((s.Head+s.Size)%len(s.Ring), key, scope, deadline)
	return evicted
}

func (s *Set) put(slot int, key ids.CallKey, scope Scope, deadline time.Duration) {
	s.Ring[slot] = Entry{
		Key:      key,
		Deadline: deadline,
	}
	s.Scopes[slot] = scope
	s.Size++
	s.ScopeByKey[key] = scope
}

func (s *Set) Expire(now time.Duration) {
	for s.Size > 0 && s.Ring[s.Head].Deadline <= now {
		s.removeOldest()
	}
}

func (s *Set) removeOldest() {
	delete(s.ScopeByKey, s.Ring[s.Head].Key)
	s.Ring[s.Head] = Entry{}
	s.Head = (s.Head + 1) % len(s.Ring)
	s.Size--
}

func (s *Set) grow() {
	if s.Size < len(s.Ring) {
		return
	}
	capacity := min(max(growthFactor*len(s.Ring), minCapacity), s.Limit)
	ring, scopes := make([]Entry, capacity), make([]Scope, capacity)
	for i := range s.Size {
		slot := (s.Head + i) % len(s.Ring)
		ring[i], scopes[i] = s.Ring[slot], s.Scopes[slot]
	}
	s.Ring, s.Scopes = ring, scopes
	s.Head = 0
}
