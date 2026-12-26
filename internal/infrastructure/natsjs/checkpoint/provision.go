package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	fieldMaxBytes   = "max_bytes"
	fieldDuplicates = "duplicates"
)

func Provision(ctx context.Context, conn *natsjs.Conn, options *Options) ([]natsjs.Drift, error) {
	if err := options.validateBuckets(dedupWindow); err != nil {
		return nil, err
	}
	control, err := conn.ControlJetStream()
	if err != nil {
		return nil, translate(err)
	}
	overused, err := ensureBuckets(ctx, control, options, dedupWindow)
	return overused, translate(err)
}

func ensureBuckets(
	ctx context.Context,
	js jetstream.JetStream,
	options *Options,
	window time.Duration,
) ([]natsjs.Drift, error) {
	var overused []natsjs.Drift
	wants := bucketWants(options, window)
	for i := range wants {
		found, err := ensureStream(ctx, js, &wants[i])
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", wants[i].config.Name, err)
		}
		overused = append(overused, found...)
	}
	return overused, nil
}

func checkBucket(ctx context.Context, js jetstream.JetStream, want *bucketWant) ([]natsjs.Drift, error) {
	info, err := natsjs.StreamInfo(ctx, js, want.config.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("%w: no bucket %s", ErrNotProvisioned, want.config.Name)
	}
	if err != nil {
		return nil, err
	}
	return provisioned(&info.Config, want)
}

func provisioned(have *jetstream.StreamConfig, want *bucketWant) ([]natsjs.Drift, error) {
	if err := want.drift(have); err != nil {
		return nil, err
	}
	bytes, bytesErr := natsjs.CheckLimit(have.Name, fieldMaxBytes, want.config.MaxBytes, have.MaxBytes)
	window, windowErr := natsjs.CheckLimit(have.Name, fieldDuplicates, want.config.Duplicates, have.Duplicates)
	if err := errors.Join(bytesErr, windowErr); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotProvisioned, err)
	}
	return append(bytes, window...), nil
}
