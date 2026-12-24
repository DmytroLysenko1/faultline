package matcher

import (
	"cmp"
	"errors"
	"fmt"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrInvalidLimits = errors.New("invalid matcher limits")

const (
	FieldTTL          fielderr.Name = "matcher.TTL"
	FieldMaxPending   fielderr.Name = "matcher.MaxPending"
	FieldTombstoneTTL fielderr.Name = "matcher.TombstoneTTL"
)

const (
	MinServedTTL          = time.Second
	MaxServedTTL          = 5 * time.Minute
	MaxServedPending      = 1_000_000
	MinServedTombstoneTTL = time.Second
	MaxServedTombstoneTTL = 10 * time.Minute
)

const disputedStepsPerTTL = 4

type bounds struct {
	ttl           fielderr.Limit[time.Duration]
	maxPending    fielderr.Limit[int]
	tombstoneTTL  fielderr.Limit[time.Duration]
	maxTombstones fielderr.Limit[int]
}

func servedBounds() *bounds {
	return &bounds{
		ttl:           fielderr.Durations(FieldTTL).Between(MinServedTTL, MaxServedTTL),
		maxPending:    fielderr.Counts(FieldMaxPending).AtMost(MaxServedPending),
		tombstoneTTL:  fielderr.Durations(FieldTombstoneTTL).Between(MinServedTombstoneTTL, MaxServedTombstoneTTL),
		maxTombstones: fielderr.Counts(tombstone.FieldMaxTombstones).AtMost(tombstone.MaxServedTombstones),
	}
}

type Limits struct {
	TTL           time.Duration
	MaxPending    int
	TombstoneTTL  time.Duration
	MaxTombstones int
}

func (l Limits) Validate() error {
	return l.validate(&bounds{})
}

func (l Limits) ValidateServed() error {
	return l.validate(servedBounds())
}

func (l Limits) validate(limits *bounds) error {
	return errors.Join(
		cmp.Or(l.checkTTL(), limits.ttl.Check(l.TTL)),
		cmp.Or(l.checkMaxPending(), limits.maxPending.Check(l.MaxPending)),
		cmp.Or(limits.tombstoneTTL.Check(l.TombstoneTTL), l.checkTombstoneTTL()),
		cmp.Or(tombstone.ValidateLimit(l.MaxTombstones), limits.maxTombstones.Check(l.MaxTombstones)),
	)
}

func (l Limits) checkTTL() error {
	if l.TTL > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldTTL,
		Err:   fmt.Errorf("%s %w", l.TTL, fielderr.ErrNotPositive),
	}
}

func (l Limits) checkMaxPending() error {
	if l.MaxPending > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldMaxPending,
		Err:   fmt.Errorf("%d %w", l.MaxPending, fielderr.ErrNotPositive),
	}
}

func (l Limits) checkTombstoneTTL() error {
	if l.TombstoneTTL >= l.TTL {
		return nil
	}
	return &fielderr.Error{
		Field: FieldTombstoneTTL,
		Err:   fmt.Errorf("%s %w", l.TombstoneTTL, fielderr.ErrBelow),
		Bound: fielderr.Bound{
			Field: FieldTTL,
			Value: l.TTL.String(),
		},
	}
}

type pendingHalf struct {
	Key       ids.CallKey
	Service   resource.ServiceRef
	Deadline  time.Duration
	Side      role.Role
	Failed    bool
	Interval  eventtime.Interval
	Operation operation.Operation
}

type Matcher struct {
	Limits       Limits
	PendingByKey map[ids.CallKey]int
	Pending      pendingQueue
	Tombstones   tombstone.Set
	Stats        Stats
	Clock        clock.Monotonic
	WrittenAt    time.Time
	Lost         func(call.Lost)
}

func New(limits Limits) (*Matcher, error) {
	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	tombstones, err := tombstone.New(limits.MaxTombstones)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	return &Matcher{
		Limits:       limits,
		PendingByKey: make(map[ids.CallKey]int),
		Pending:      newPendingQueue(limits.MaxPending),
		Tombstones:   tombstones,
	}, nil
}

func (m *Matcher) Begin(stampedAt, writtenAt time.Time) {
	waited := writtenAt.Sub(m.WrittenAt)
	m.WrittenAt = writtenAt
	m.Clock.AdvanceAtMost(max(waited, m.Limits.TTL/disputedStepsPerTTL), stampedAt)
}

func (m *Matcher) Match(observed *span.Span, now time.Time) (call.Call, Outcome) {
	key, side := role.Of(observed)
	if !m.Stats.Observe(side) {
		return call.Call{}, unpaired(side)
	}
	at := m.Clock.Advance(now)
	arrived := m.halfOf(observed, key, side, at)
	waiting, outcome := m.admit(arrived)
	if outcome != OutcomeMatched {
		return call.Call{}, outcome
	}
	return m.complete(waiting, arrived, at), outcome
}

func (m *Matcher) halfOf(
	observed *span.Span,
	key ids.CallKey,
	side role.Role,
	at time.Duration,
) *pendingHalf {
	return &pendingHalf{
		Key:       key,
		Side:      side,
		Service:   observed.Service,
		Failed:    observed.Failed,
		Deadline:  at + m.Limits.TTL,
		Interval:  observed.Interval,
		Operation: observed.Operation,
	}
}

func (m *Matcher) admit(arrived *pendingHalf) (waiting int, outcome Outcome) {
	waiting, found := m.PendingByKey[arrived.Key]
	switch {
	case m.isDuplicate(arrived, waiting, found):
		m.Stats.RecordDuplicate()
		return waiting, OutcomeDuplicate
	case !found:
		m.wait(arrived)
		return waiting, OutcomeWaiting
	}
	return waiting, OutcomeMatched
}

func (m *Matcher) Expire(now time.Time) []call.Unanswered {
	at := m.Clock.Advance(now)
	m.Tombstones.Expire(at)
	var callers []call.Unanswered
	for {
		half, expired := m.popExpired(at)
		if !expired {
			return callers
		}
		if caller, unanswered := m.settleExpired(&half, at); unanswered {
			callers = append(callers, caller)
		}
	}
}

func (m *Matcher) isDuplicate(arrived *pendingHalf, waiting int, found bool) bool {
	if m.Tombstones.Suppresses(arrived.Key, arrived.Side) {
		return true
	}
	return found && m.Pending.At(waiting).sameSideAs(arrived)
}

func (m *Matcher) complete(waiting int, arrived *pendingHalf, at time.Duration) call.Call {
	other := m.remove(waiting)
	m.Stats.RecordMatch()
	m.addTombstone(arrived.Key, tombstone.BothSides, at)
	return other.callWith(arrived)
}

func (m *Matcher) popExpired(at time.Duration) (pendingHalf, bool) {
	front, found := m.Pending.Front()
	if !found || m.Pending.At(front).Deadline > at {
		return pendingHalf{}, false
	}
	half := m.remove(front)
	m.Stats.RecordExpiry(half.Side)
	return half, true
}

func (m *Matcher) settleExpired(half *pendingHalf, at time.Duration) (call.Unanswered, bool) {
	unanswered, isCaller := half.unanswered()
	if isCaller {
		m.addTombstone(half.Key, tombstone.CallerOnly, at)
		return unanswered, true
	}
	m.report(half.lost(false))
	return unanswered, isCaller
}

func (m *Matcher) wait(half *pendingHalf) {
	if m.Pending.Len() >= m.Limits.MaxPending {
		m.evictOldest()
	}
	m.PendingByKey[half.Key] = m.Pending.PushBack(half)
	m.Stats.RecordWait()
}

func (m *Matcher) evictOldest() {
	oldest, _ := m.Pending.Front()
	half := m.remove(oldest)
	m.Stats.RecordEviction(half.Side)
	m.report(half.lost(true))
}

func (m *Matcher) remove(slot int) pendingHalf {
	half := m.Pending.Remove(slot)
	delete(m.PendingByKey, half.Key)
	return half
}

func (m *Matcher) addTombstone(
	key ids.CallKey,
	scope tombstone.Scope,
	at time.Duration,
) {
	if m.Tombstones.Add(key, scope, at+m.Limits.TombstoneTTL) {
		m.Stats.RecordTombstoneEviction()
	}
}

func (h *pendingHalf) sameSideAs(other *pendingHalf) bool {
	return h.Side == other.Side
}

func (h *pendingHalf) callWith(other *pendingHalf) call.Call {
	caller, callee := h, other
	if h.Side == role.Callee {
		caller, callee = other, h
	}
	return call.Between(new(caller.party()), new(callee.party()))
}

func (h *pendingHalf) unanswered() (call.Unanswered, bool) {
	if h.Side != role.Caller {
		return call.Unanswered{}, false
	}
	return call.Unanswered{
		Service: h.Service,
		Failed:  h.Failed,
	}, true
}

func (h *pendingHalf) lost(evicted bool) call.Lost {
	return call.Lost{
		Service: h.Service,
		Side:    h.Side,
		Failed:  h.Failed,
		Evicted: evicted,
	}
}

func (m *Matcher) report(half call.Lost) {
	if m.Lost != nil {
		m.Lost(half)
	}
}

func (h *pendingHalf) party() call.Party {
	return call.Party{
		Service:   h.Service,
		Failed:    h.Failed,
		Interval:  h.Interval,
		Operation: h.Operation,
	}
}
