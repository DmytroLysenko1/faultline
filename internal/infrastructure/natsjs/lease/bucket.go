package lease

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	bucketStream   = natsjs.KVStreamPrefix + Bucket
	keyHistory     = 1
	bucketAttempt  = time.Second
	bucketRetryGap = time.Second
)

func deleterOf(kv jetstream.KeyValue) deleteAt {
	return func(ctx context.Context, key string, revision uint64) error {
		return kv.Delete(ctx, key, jetstream.LastRevision(revision))
	}
}

func openBucket(ctx context.Context, js jetstream.JetStream, options *Options) (opening, error) {
	kv, err := createOrOpen(ctx, js, options)
	if err != nil {
		return opening{}, err
	}
	if err := fitMaxAge(ctx, js, kv, options); err != nil {
		return opening{}, err
	}
	return opening{
		kv:    kv,
		below: ErrBucketDrift,
	}, nil
}

func fitMaxAge(
	ctx context.Context,
	js jetstream.JetStream,
	kv jetstream.KeyValue,
	options *Options,
) error {
	status, err := checkedStatus(ctx, kv, options)
	if err != nil {
		return err
	}
	if status.TTL() == options.TTL {
		return nil
	}
	if err := resize(ctx, js, new(status.Config()), options.TTL); err != nil {
		return err
	}
	return fittedTo(ctx, kv, options)
}

func fittedTo(ctx context.Context, kv jetstream.KeyValue, options *Options) error {
	status, err := checkedStatus(ctx, kv, options)
	if err != nil {
		return err
	}
	if status.TTL() != options.TTL {
		return fmt.Errorf("%w: max age %s after setting it to %s", ErrBucketDrift, status.TTL(), options.TTL)
	}
	return nil
}

func createOrOpen(
	ctx context.Context,
	js jetstream.JetStream,
	options *Options,
) (jetstream.KeyValue, error) {
	var kv jetstream.KeyValue
	refusal := retrying(ctx, func(attempt context.Context) error {
		var err error
		kv, err = js.CreateKeyValue(attempt, jetstream.KeyValueConfig{
			Bucket:   Bucket,
			TTL:      options.TTL,
			History:  keyHistory,
			Storage:  jetstream.FileStorage,
			Replicas: options.Topology.Replicas,
		})
		return err
	})
	if refusal == nil {
		return kv, nil
	}
	if _, err := natsjs.FoundAfterRefusal(ctx, js, bucketStream, refusal); err != nil {
		return nil, fmt.Errorf("create lease bucket: %w", err)
	}
	return openExisting(ctx, js)
}

func openExisting(ctx context.Context, js jetstream.JetStream) (jetstream.KeyValue, error) {
	var kv jetstream.KeyValue
	err := retrying(ctx, func(attempt context.Context) error {
		var err error
		kv, err = js.KeyValue(attempt, Bucket)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("open lease bucket: %w", err)
	}
	return kv, nil
}

func checkedStatus(
	ctx context.Context,
	kv jetstream.KeyValue,
	options *Options,
) (jetstream.KeyValueStatus, error) {
	var status jetstream.KeyValueStatus
	err := retrying(ctx, func(attempt context.Context) error {
		var err error
		status, err = kv.Status(attempt)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read lease bucket: %w", err)
	}
	config := status.Config()
	if config.Storage != jetstream.FileStorage || config.Replicas != options.Topology.Replicas {
		return nil, fmt.Errorf("%w: storage %s and %d replicas, want file and %d",
			ErrBucketDrift, config.Storage, config.Replicas, options.Topology.Replicas,
		)
	}
	return status, nil
}

func resize(
	ctx context.Context,
	js jetstream.JetStream,
	config *jetstream.KeyValueConfig,
	ttl time.Duration,
) error {
	config.TTL = ttl
	err := retrying(ctx, func(attempt context.Context) error {
		_, err := js.UpdateKeyValue(attempt, *config)
		return err
	})
	if err != nil {
		return fmt.Errorf("set lease bucket max age to %s: %w", ttl, err)
	}
	return nil
}

func retrying(ctx context.Context, call func(attempt context.Context) error) error {
	return retry.Do(ctx, &retry.Policy{
		Attempt:   bucketAttempt,
		FirstWait: bucketRetryGap,
		MaxWait:   bucketRetryGap,
		Retryable: natsjs.Temporary,
	}, call)
}
