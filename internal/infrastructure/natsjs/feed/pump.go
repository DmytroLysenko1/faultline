package feed

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/semaphore"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/pkg/atomicmax"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	pullHeartbeat    = 5 * time.Second
	nextWait         = 3 * pullHeartbeat
	identityAttempt  = 2 * time.Second
	identityRetryGap = time.Second
	identityBudget   = 35 * time.Second
)

type pump struct {
	reader       reader
	stream       partitionStream
	letters      deadLetters
	pulses       pulses
	lease        partitionLease
	created      time.Time
	lastAtOpen   uint64
	partition    uint16
	maxFootprint int64
	credit       *semaphore.Weighted
	out          chan<- *delivery
	counters     *counters
	progress     *progress
	checked      string
	last         uint64
	firstStart   bool
	receivedAt   time.Time
	window       window
	seeded       bool
	idle         idle
	clock        clock
}

func newPump(source *source, start *Start, options *Options, feed *Feed) *pump {
	return &pump{
		reader:       source.reader,
		stream:       source.stream,
		letters:      source.letters,
		pulses:       source.pulses,
		lease:        feed.lease,
		created:      source.identity.Created,
		lastAtOpen:   source.identity.Last,
		partition:    options.Partition,
		maxFootprint: options.MaxFootprint,
		credit:       semaphore.NewWeighted(options.MaxBytes),
		out:          feed.deliveries,
		counters:     feed.counters,
		progress:     feed.progress,
		checked:      source.reader.Consumer(),
		last:         feed.after,
		firstStart:   !start.resumes(),
		receivedAt:   start.ReceivedAt,
		idle:         newIdle(start, options.IdleAfter, options.Clock),
		clock:        options.Clock,
	}
}

func (p *pump) run(ctx context.Context) error {
	for {
		if err := p.step(ctx); err != nil {
			return err
		}
	}
}

func (p *pump) step(ctx context.Context) error {
	next, found, err := p.next(ctx)
	if err != nil {
		return err
	}
	if err := p.confirm(ctx); err != nil {
		return err
	}
	if err := p.take(ctx, &next, found); err != nil {
		return err
	}
	return p.beat(ctx)
}

func (p *pump) take(ctx context.Context, next *message, found bool) error {
	p.idle.observed(found, next.pending)
	if !found || p.precedesStart(next.sequence) {
		return nil
	}
	return p.deliver(ctx, next)
}

func (p *pump) precedesStart(sequence uint64) bool {
	return p.firstStart && sequence <= p.last
}

func (p *pump) accept(next *message) {
	if p.precedesStart(next.sequence) {
		p.counters.beforeStart.Add(1)
		return
	}
	p.progress.reading(next)
	p.counters.read()
}

func (p *pump) next(ctx context.Context) (message, bool, error) {
	next, err := p.reader.Next(nextWait)
	if err == nil {
		p.accept(&next)
		return next, true, nil
	}
	if ctx.Err() != nil {
		return message{}, false, ctx.Err()
	}
	if errors.Is(err, nats.ErrTimeout) {
		return message{}, false, nil
	}
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return message{}, false, fmt.Errorf("%w: the stream is gone: %w", ErrStreamIdentity, err)
	}
	return message{}, false, fmt.Errorf("%w: %w", ErrConsumerLost, err)
}

func (p *pump) confirm(ctx context.Context) error {
	name := p.reader.Consumer()
	if name == p.checked {
		return nil
	}
	p.counters.resets.Add(1)
	if err := p.verify(ctx); err != nil {
		return err
	}
	p.checked = name
	return nil
}

func (p *pump) verify(ctx context.Context) error {
	giveUp := p.clock.Now().Add(identityBudget)
	for {
		again, err := p.verifyOnce(ctx, giveUp)
		if !again {
			return err
		}
	}
}

func (p *pump) verifyOnce(ctx context.Context, giveUp time.Time) (bool, error) {
	err := p.identify(ctx)
	if !retryable(ctx, err) {
		return false, settled(ctx, err)
	}
	p.counters.identityFailures.Add(1)
	if p.clock.Now().Add(identityRetryGap).After(giveUp) {
		return false, fmt.Errorf("%w: the stream did not answer for %s: %w", ErrConsumerLost, identityBudget, err)
	}
	if err := retry.Sleep(ctx, identityRetryGap); err != nil {
		return false, err
	}
	return true, nil
}

func (p *pump) identify(ctx context.Context) error {
	attempt, cancel := context.WithTimeout(ctx, identityAttempt)
	defer cancel()
	found, err := p.stream.Describe(attempt)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("%w: the stream is gone: %w", ErrStreamIdentity, err)
	}
	if err != nil {
		return err
	}
	return sameStream(found.Created, p.created)
}

func retryable(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && natsjs.Temporary(err)
}

func settled(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, ErrStreamIdentity) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: stream info: %w", ErrConsumerLost, err)
}

func (p *pump) deliver(ctx context.Context, next *message) error {
	if err := p.advance(next.sequence); err != nil {
		return err
	}
	header, err := record.ReadHeader(next.data, p.partition, p.maxFootprint)
	if err != nil {
		return p.reject(ctx, next, err)
	}
	if err := p.credit.Acquire(ctx, header.Weight); err != nil {
		return err
	}
	made, err := p.decode(next, &header)
	if err != nil {
		p.credit.Release(header.Weight)
		return p.reject(ctx, next, err)
	}
	p.idle.delivered(&made.batch)
	made.mark = p.progress.queued(next)
	return p.send(ctx, made)
}

func (p *pump) advance(sequence uint64) error {
	if sequence <= p.last {
		return fmt.Errorf("%w: position %d after %d", ErrConsumerLost, sequence, p.last)
	}
	p.counters.gaps.Add(sequence - p.last - 1)
	p.last = sequence
	p.firstStart = false
	return nil
}

func (p *pump) decode(next *message, header *record.Header) (*delivery, error) {
	made, err := p.batchOf(next, header)
	if err != nil {
		return nil, err
	}
	position := processing.Position{
		Partition: p.partition,
		Sequence:  next.sequence,
	}
	return p.delivery(&made, position, header.Weight), nil
}

func (p *pump) batchOf(next *message, header *record.Header) (batch.Batch, error) {
	if header.Kind == record.KindHeartbeat {
		return batch.Heartbeat(p.timesOf(next, header)), nil
	}
	atomicmax.Raise(&p.counters.skew, int64(next.stamped.Sub(header.WrittenAt).Abs()))
	spans, err := record.Decode(next.data, *header)
	if err != nil {
		return batch.Batch{}, err
	}
	made, err := batch.NewOwning(spans)
	if err != nil {
		return batch.Batch{}, err
	}
	made.Times = p.timesOf(next, header)
	return made, nil
}

func (p *pump) timesOf(next *message, header *record.Header) batch.Times {
	return batch.Times{
		ReceivedAt: p.stamp(next.stamped, header.WrittenAt),
		StampedAt:  next.stamped,
		WrittenAt:  header.WrittenAt,
	}
}

func (p *pump) stamp(leader, writer time.Time) time.Time {
	observed := leader
	if writer.Before(leader) {
		observed = writer
	}
	if observed.Before(p.receivedAt) {
		p.counters.clamped.Add(1)
		return p.receivedAt
	}
	p.receivedAt = observed
	return observed
}

func (p *pump) delivery(made *batch.Batch, position processing.Position, weight int64) *delivery {
	return &delivery{
		batch:    *made,
		bytes:    weight,
		position: position,
		credit:   p.credit,
		counters: p.counters,
	}
}

func (p *pump) send(ctx context.Context, made *delivery) error {
	heartbeat := made.batch.Heartbeat
	select {
	case p.out <- made:
		p.counters.handed(heartbeat)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
