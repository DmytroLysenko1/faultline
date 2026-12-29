package natsjs

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const freshReport = 1500 * time.Millisecond

func CreateStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if !judgedByReports(js.Conn(), want) {
		return create(ctx, js, want)
	}
	refusal := createOnFreshReports(ctx, js, want)
	if !Full(refusal) {
		return refusal
	}
	second := createOnFreshReports(ctx, js, want)
	if second == nil || Replied(second) {
		return second
	}
	return fmt.Errorf("%w: no second answer: %w", refusal, cmp.Or(ctx.Err(), second))
}

func judgedByReports(conn *nats.Conn, want *jetstream.StreamConfig) bool {
	oneServer := conn.ConnectedClusterName() == "" && conn.IsConnected()
	return want.MaxBytes > 0 && !oneServer
}

func createOnFreshReports(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if err := retry.Sleep(ctx, freshReport); err != nil {
		return err
	}
	return create(ctx, js, want)
}

func create(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	return retrying(ctx, func(attempt context.Context) error {
		_, err := js.CreateStream(attempt, *want)
		return err
	})
}
