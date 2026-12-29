package natsjs

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const freshReport = 1500 * time.Millisecond

func CreateStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if want.MaxBytes <= 0 || oneServer(js.Conn()) {
		return create(ctx, js, want)
	}
	refusal := createOnFreshReports(ctx, js, want)
	if !Full(refusal) {
		return refusal
	}
	second := createOnFreshReports(ctx, js, want)
	if definite(second) {
		return second
	}
	return fmt.Errorf("%w: no second answer: %w", refusal, cmp.Or(ctx.Err(), second))
}

type clusterLink interface {
	IsConnected() bool
	ConnectedClusterName() string
}

func oneServer(link clusterLink) bool {
	return link.IsConnected() && link.ConnectedClusterName() == "" && link.IsConnected()
}

func definite(answer error) bool {
	return answer == nil || Replied(answer) && !Temporary(answer)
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
