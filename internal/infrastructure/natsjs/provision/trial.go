package provision

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	trialStream     = "zz-room"
	trialAttempt    = 2 * time.Second
	trialFreeWithin = 3 * time.Second
	trialFreeWait   = 100 * time.Millisecond
	oneMoreCopy     = 1

	codeSingleServer jetstream.ErrorCode = 10074

	placementTaken = "no suitable peers for placement"
	placementFull  = placementTaken + ", insufficient storage"
)

var errTrialKept = errors.New("the stream of the room check may still hold its space, run faultline provision again")

type roomAnswer struct {
	Unproven bool
	Cause    error
}

type roomTrial struct {
	js       jetstream.JetStream
	replicas int
}

func (t roomTrial) run(ctx context.Context, bytes int64) roomAnswer {
	if err := t.free(ctx); err != nil {
		return unprovenBy(ctx, err)
	}
	refusal := t.hold(ctx, &jetstream.StreamConfig{
		MaxBytes: bytes,
		Replicas: t.replicas,
	})
	if refusal == nil {
		return roomAnswer{}
	}
	return t.judge(ctx, refusal)
}

func (t roomTrial) judge(ctx context.Context, refusal error) roomAnswer {
	if !storageRefused(refusal) {
		return unprovenBy(ctx, refusal)
	}
	spare := t.hold(ctx, &jetstream.StreamConfig{
		Replicas: t.replicas + oneMoreCopy,
	})
	if errors.Is(spare, errTrialKept) {
		return unprovenBy(ctx, spare)
	}
	if !everyServerHolds(spare) {
		return unprovenBy(ctx, refusal)
	}
	return roomAnswer{
		Cause: refusal,
	}
}

func unprovenBy(ctx context.Context, cause error) roomAnswer {
	if errors.Is(cause, errTrialKept) {
		return roomAnswer{
			Cause: cause,
		}
	}
	if err := stopped(ctx.Err()); err != nil {
		return roomAnswer{
			Cause: err,
		}
	}
	return roomAnswer{
		Unproven: true,
		Cause:    cause,
	}
}

func stopped(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("check the room for the streams: %w", err)
}

func (t roomTrial) hold(ctx context.Context, config *jetstream.StreamConfig) error {
	config.Name = trialStream
	whole := context.WithoutCancel(ctx)
	refusal := retry.Attempt(whole, trialAttempt, func(attempt context.Context) error {
		_, err := t.js.CreateStream(attempt, *config)
		return err
	})
	if err := t.free(whole); err != nil {
		return fmt.Errorf("%w: %w", errTrialKept, err)
	}
	return refusal
}

func (t roomTrial) free(ctx context.Context) error {
	var last error
	err := retry.Attempt(ctx, trialFreeWithin, func(window context.Context) error {
		return retry.Do(window, &retry.Policy{
			Attempt:   trialAttempt,
			FirstWait: trialFreeWait,
			MaxWait:   trialFreeWait,
			Retryable: natsjs.Temporary,
		}, func(attempt context.Context) error {
			last = t.js.DeleteStream(attempt, trialStream)
			return last
		})
	})
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return last
	}
	return nil
}

func storageRefused(err error) bool {
	return natsjs.HasCode(err, natsjs.CodeStorageResources) || everyServerFull(err)
}

func everyServerFull(err error) bool {
	return placementRefused(err, placementFull)
}

func everyServerHolds(err error) bool {
	return natsjs.HasCode(err, codeSingleServer) || placementRefused(err, placementTaken)
}

func placementRefused(err error, description string) bool {
	answer, found := errors.AsType[*jetstream.APIError](err)
	return found && answer.ErrorCode == natsjs.CodeNoSuitablePeers && answer.Description == description
}
