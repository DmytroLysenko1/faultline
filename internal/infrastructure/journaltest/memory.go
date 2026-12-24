package journaltest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
)

var (
	ErrInvalidLimits = errors.New("invalid journal limits")
	ErrInvalidMax    = errors.New("receive limit must be positive")
	errClosed        = errors.New("journal is closed")
)

type Limits struct {
	MaxBytes   int64
	MaxBatches int
	IdleAfter  time.Duration
}

func (l Limits) valid() bool {
	return l.MaxBytes >= 1 && l.MaxBatches >= 1 && l.IdleAfter > 0
}

type Clock interface {
	Now() time.Time
}

type Memory struct {
	limits   Limits
	source   Clock
	lock     sync.Mutex
	latest   time.Time
	idle     batch.IdleRule
	queue    chan entry
	closed   bool
	held     Stats
	appended uint64
}

func NewMemory(limits Limits, source Clock) (*Memory, error) {
	if source == nil {
		panic("journaltest: NewMemory needs a clock")
	}
	if !limits.valid() {
		return nil, fmt.Errorf("%w: %+v", ErrInvalidLimits, limits)
	}
	return &Memory{
		limits: limits,
		source: source,
		idle: batch.IdleRule{
			After: limits.IdleAfter,
		},
		queue: make(chan entry, limits.MaxBatches),
	}, nil
}

func (j *Memory) Append(ctx context.Context, spans []span.Span) error {
	next, err := j.measure(spans)
	if err != nil {
		return err
	}
	j.lock.Lock()
	defer j.lock.Unlock()
	if j.closed {
		return fmt.Errorf("append: %w", ingest.NotAttempted(errClosed))
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("append: %w", err)
	}
	return j.enqueueLocked(&next)
}

func (j *Memory) Close() {
	j.lock.Lock()
	defer j.lock.Unlock()
	if j.closed {
		return
	}
	j.closed = true
	close(j.queue)
}

func (j *Memory) Stats() Stats {
	j.lock.Lock()
	defer j.lock.Unlock()
	return j.held
}

func (j *Memory) measure(spans []span.Span) (entry, error) {
	unstamped, err := batch.NewOwning(spans)
	if err != nil {
		return entry{}, fmt.Errorf("append: %w", err)
	}
	measured := entry{
		batch: unstamped,
		size:  unstamped.Footprint(),
	}
	if capacity := j.limits.MaxBytes; measured.size > capacity {
		return entry{}, fmt.Errorf("append %d bytes, capacity %d: %w", measured.size, capacity, ingest.ErrBatchTooLarge)
	}
	return measured, nil
}

func (j *Memory) enqueueLocked(next *entry) error {
	if err := j.roomLocked(next); err != nil {
		return err
	}
	j.stampLocked(&next.batch)
	if j.idle.DueBefore(&next.batch) && j.roomForHeartbeatLocked() {
		j.pushLocked(new(heartbeatBefore(&next.batch)))
	}
	j.pushLocked(next)
	return nil
}

func (j *Memory) roomLocked(next *entry) error {
	if held, capacity := j.held.Bytes, j.limits.MaxBytes; held+next.size > capacity {
		return fmt.Errorf("append %d bytes, %d of %d held: %w", next.size, held, capacity, ingest.ErrOverloaded)
	}
	if j.freeSlotsLocked() == 0 {
		return fmt.Errorf("append: queue of %d batches is full: %w", j.limits.MaxBatches, ingest.ErrOverloaded)
	}
	return nil
}

func (j *Memory) pulseIfIdle() {
	j.lock.Lock()
	defer j.lock.Unlock()
	if j.closed || !j.roomForHeartbeatLocked() {
		return
	}
	pulse := entry{
		batch: batch.Batch{
			Heartbeat: true,
		},
	}
	j.stampLocked(&pulse.batch)
	if j.idle.Due(pulse.batch.ReceivedAt) {
		j.pushLocked(&pulse)
	}
}

func (j *Memory) freeSlotsLocked() int {
	return cap(j.queue) - len(j.queue)
}

func (j *Memory) roomForHeartbeatLocked() bool {
	return j.freeSlotsLocked() > 1
}

func (j *Memory) pushLocked(next *entry) {
	j.appended++
	next.sequence = j.appended
	j.queue <- *next
	j.idle.Record(&next.batch)
	j.held = j.held.with(next)
}

func (j *Memory) stampLocked(made *batch.Batch) {
	now := j.source.Now()
	if now.After(j.latest) {
		j.latest = now
	}
	made.Times = batch.Times{
		ReceivedAt: j.latest,
		StampedAt:  now,
		WrittenAt:  now,
	}
}
