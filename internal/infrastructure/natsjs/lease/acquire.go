package lease

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

type opening struct {
	kv    jetstream.KeyValue
	notes []natsjs.Drift
	below error
}

type opener func(ctx context.Context, js jetstream.JetStream, options *Options) (opening, error)

func Acquire(ctx context.Context, conn *natsjs.Conn, options *Options) (*Lease, []natsjs.Drift, error) {
	if err := options.validateClock(); err != nil {
		return nil, nil, err
	}
	opened, err := openWith(ctx, conn, options, provisionedBucket)
	if err != nil {
		return nil, nil, err
	}
	held, err := claimConfirmed(ctx, opened, options)
	if err != nil {
		return nil, nil, err
	}
	return held, opened.notes, nil
}

func openWith(ctx context.Context, conn *natsjs.Conn, options *Options, open opener) (opening, error) {
	if err := options.validate(); err != nil {
		return opening{}, err
	}
	js, err := conn.ControlJetStream()
	if err != nil {
		return opening{}, err
	}
	return open(ctx, js, options)
}

func claimConfirmed(ctx context.Context, opened opening, options *Options) (*Lease, error) {
	held, err := claim(ctx, opened.kv, deleterOf(opened.kv), options.TTL, options)
	if err != nil {
		return nil, err
	}
	if err := confirmTTL(ctx, &opened, options); err != nil {
		held.abandon(ctx)
		return nil, err
	}
	return held, nil
}

func confirmTTL(ctx context.Context, opened *opening, options *Options) error {
	status, err := checkedStatus(ctx, opened.kv, options)
	if err != nil {
		return err
	}
	if status.TTL() < options.TTL {
		return fmt.Errorf("%w: max age fell to %s below %s while acquiring", opened.below, status.TTL(), options.TTL)
	}
	return nil
}

func claim(
	ctx context.Context,
	store keyValue,
	deleteKey deleteAt,
	maxAge time.Duration,
	options *Options,
) (*Lease, error) {
	lease := newLease(store, deleteKey, maxAge, options, rand.Text())
	for {
		started := lease.now()
		if lease.claimOnce(ctx, started) {
			return lease, nil
		}
		if err := retry.Sleep(ctx, started+options.RetryEvery-lease.now()); err != nil {
			lease.abandon(ctx)
			return nil, fmt.Errorf("acquire lease %s: %w", lease.key, errors.Join(err, lease.attempt))
		}
	}
}

func (l *Lease) abandon(ctx context.Context) {
	l.released.Store(true)
	releasing, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := l.reclaimOwnWrite(releasing); err != nil {
		return
	}
	if err := l.deleteAt(releasing, l.key, l.revision); err != nil {
		l.counters.releaseFailures.Add(1)
	}
}

func (l *Lease) claimOnce(ctx context.Context, sent time.Duration) bool {
	attempt, cancel := context.WithTimeout(ctx, l.options.AttemptTime)
	defer cancel()
	revision, err := l.store.Create(attempt, l.key, l.token)
	if err == nil {
		l.claimed(sent, revision)
		return true
	}
	l.remember(ctx, err)
	if !errors.Is(err, jetstream.ErrKeyExists) {
		return false
	}
	if err := l.reclaimOwnWrite(attempt); err != nil {
		l.remember(ctx, err)
		return false
	}
	sent = l.now()
	revision, err = l.store.Update(attempt, l.key, l.token, l.revision)
	if err != nil {
		l.attempt = fmt.Errorf("retake the key this instance wrote: %w", err)
		return false
	}
	l.claimed(sent, revision)
	return true
}

func (l *Lease) claimed(sent time.Duration, revision uint64) {
	l.wrote(sent, revision)
	l.Epoch = revision
}

func (l *Lease) remember(ctx context.Context, err error) {
	if ctx.Err() == nil {
		l.attempt = err
	}
}
