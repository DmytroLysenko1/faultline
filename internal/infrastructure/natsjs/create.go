package natsjs

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const freshReport = 1500 * time.Millisecond

func CreateStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if !judgedByReports(js, want) {
		return create(ctx, js, want)
	}
	if err := retry.Sleep(ctx, freshReport); err != nil {
		return err
	}
	refusal := create(ctx, js, want)
	if !Full(refusal) {
		return refusal
	}
	if err := retry.Sleep(ctx, freshReport); err != nil {
		return fmt.Errorf("%w: not asked again: %w", refusal, err)
	}
	return create(ctx, js, want)
}

func judgedByReports(js jetstream.JetStream, want *jetstream.StreamConfig) bool {
	return want.MaxBytes > 0 && js.Conn().ConnectedClusterName() != ""
}

func create(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	return retrying(ctx, func(attempt context.Context) error {
		_, err := js.CreateStream(attempt, *want)
		return err
	})
}
