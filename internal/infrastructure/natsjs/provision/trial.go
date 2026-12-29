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
	trialStream       = "zz-room"
	trialSettleWithin = 3 * time.Second
	trialFreeWithin   = 3 * time.Second
	trialAttempt      = time.Second
	trialFirstWait    = 100 * time.Millisecond
	trialMaxWait      = time.Second
	withoutLimit      = -1
	oneMoreCopy       = 1

	codeSingleServer jetstream.ErrorCode = 10074

	placementTaken = "no suitable peers for placement"
	placementFull  = placementTaken + ", insufficient storage"
)

var errTrialKept = errors.New("the stream of the room check may still hold its space, run faultline provision again")

type roomVerdict uint8

const (
	roomFailed roomVerdict = iota
	roomFits
	roomMissing
	roomUnproven
)

type roomAnswer struct {
	Verdict roomVerdict
	Cause   error
}

type roomTrial struct {
	js       jetstream.JetStream
	replicas int
}

func (t roomTrial) run(ctx context.Context, bytes int64) roomAnswer {
	if err := t.free(ctx); err != nil {
		return unprovenBy(ctx, err)
	}
	refusal := t.hold(ctx, bytes, t.replicas)
	if refusal == nil {
		return roomAnswer{
			Verdict: roomFits,
		}
	}
	return t.judge(ctx, refusal)
}

func (t roomTrial) judge(ctx context.Context, refusal error) roomAnswer {
	if !storageRefused(refusal) {
		return unprovenBy(ctx, refusal)
	}
	spare := t.hold(ctx, withoutLimit, t.replicas+oneMoreCopy)
	if errors.Is(spare, errTrialKept) {
		return unprovenBy(ctx, spare)
	}
	if !everyServerHolds(spare) {
		return unprovenBy(ctx, refusal)
	}
	return roomAnswer{
		Verdict: roomMissing,
		Cause:   refusal,
	}
}

func unprovenBy(ctx context.Context, cause error) roomAnswer {
	if errors.Is(cause, errTrialKept) {
		return roomAnswer{
			Verdict: roomFailed,
			Cause:   cause,
		}
	}
	if err := ctx.Err(); err != nil {
		return roomAnswer{
			Verdict: roomFailed,
			Cause:   fmt.Errorf("check the room for the streams: %w", err),
		}
	}
	return roomAnswer{
		Verdict: roomUnproven,
		Cause:   cause,
	}
}

func (t roomTrial) hold(ctx context.Context, bytes int64, replicas int) error {
	whole := context.WithoutCancel(ctx)
	refusal := t.create(whole, &jetstream.StreamConfig{
		Name:     trialStream,
		Storage:  jetstream.FileStorage,
		MaxBytes: bytes,
		Replicas: replicas,
	})
	if err := t.free(whole); err != nil {
		return fmt.Errorf("%w: %w", errTrialKept, err)
	}
	return refusal
}

func (t roomTrial) create(ctx context.Context, config *jetstream.StreamConfig) error {
	return lastTry(ctx, trialSettleWithin, &retry.Policy{
		Attempt:   trialSettleWithin,
		FirstWait: trialFirstWait,
		MaxWait:   trialMaxWait,
		Retryable: everyServerFull,
	}, func(attempt context.Context) error {
		_, err := t.js.CreateStream(attempt, *config)
		return err
	})
}

func (t roomTrial) free(ctx context.Context) error {
	err := lastTry(ctx, trialFreeWithin, &retry.Policy{
		Attempt:   trialAttempt,
		FirstWait: trialFirstWait,
		MaxWait:   trialMaxWait,
		Retryable: natsjs.Temporary,
	}, func(attempt context.Context) error {
		return t.js.DeleteStream(attempt, trialStream)
	})
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	return err
}

func lastTry(ctx context.Context, within time.Duration, policy *retry.Policy, call func(context.Context) error) error {
	var last error
	_ = retry.Attempt(ctx, within, func(window context.Context) error {
		return retry.Do(window, policy, func(attempt context.Context) error {
			last = call(attempt)
			return last
		})
	})
	return last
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
