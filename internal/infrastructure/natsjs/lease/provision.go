package lease

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const fieldMaxAge = "max_age"

func Provision(ctx context.Context, conn *natsjs.Conn, options *Options) error {
	_, err := openWith(ctx, conn, options, openBucket)
	return err
}

func openByMode(ctx context.Context, js jetstream.JetStream, options *Options) (opening, error) {
	if options.Mode == natsjs.VerifyProvisioned {
		return provisionedBucket(ctx, js, options)
	}
	return openBucket(ctx, js, options)
}

func provisionedBucket(ctx context.Context, js jetstream.JetStream, options *Options) (opening, error) {
	kv, err := openExisting(ctx, js)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return opening{}, fmt.Errorf("%w: no bucket %s", ErrNotProvisioned, Bucket)
	}
	if err != nil {
		return opening{}, err
	}
	status, err := checkedStatus(ctx, kv, options)
	if err != nil {
		return opening{}, err
	}
	notes, err := natsjs.CheckLimit(Bucket, fieldMaxAge, options.TTL, status.TTL())
	if err != nil {
		return opening{}, fmt.Errorf("%w: %w", ErrNotProvisioned, err)
	}
	return opening{
		kv:    kv,
		notes: notes,
		below: ErrNotProvisioned,
	}, nil
}
