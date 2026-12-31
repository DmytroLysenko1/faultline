package tokens

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	attemptTimeout = time.Second
	firstRetryWait = 100 * time.Millisecond
	lastRetryWait  = time.Second
)

var (
	ErrInvalidOptions = errors.New("invalid token bucket options")
	ErrNeedsRecreate  = errors.New("token bucket drift cannot be fixed in place")
)

func CreateBucket(ctx context.Context, conn *natsjs.Conn, replicas int) error {
	if err := validReplicas(replicas); err != nil {
		return err
	}
	ctx, cancel := bounded(ctx)
	defer cancel()
	js, err := conn.ControlJetStream()
	if err != nil {
		return err
	}
	refusal := create(ctx, js, replicas)
	if refusal == nil {
		return nil
	}
	_, err = foundAfterRefusal(ctx, js, refusal)
	return err
}

func reconcileBucket(ctx context.Context, conn *natsjs.Conn, replicas int) error {
	if err := validReplicas(replicas); err != nil {
		return err
	}
	ctx, cancel := bounded(ctx)
	defer cancel()
	js, err := conn.ControlJetStream()
	if err != nil {
		return err
	}
	actual, err := readConfig(ctx, js)
	if errors.Is(err, ErrBucketMissing) {
		return createReconciled(ctx, js, replicas)
	}
	if err != nil {
		return err
	}
	return reconcile(ctx, js, actual, replicas)
}

func createReconciled(ctx context.Context, js jetstream.JetStream, replicas int) error {
	refusal := create(ctx, js, replicas)
	if refusal == nil {
		return nil
	}
	found, err := foundAfterRefusal(ctx, js, refusal)
	if err != nil {
		return err
	}
	return reconcile(ctx, js, found, replicas)
}

func create(ctx context.Context, js jetstream.JetStream, replicas int) error {
	return retrying(ctx, func(attempt context.Context) error {
		_, err := js.CreateStream(attempt, desiredConfig(replicas))
		return err
	})
}

func foundAfterRefusal(
	ctx context.Context,
	js jetstream.JetStream,
	refusal error,
) (*jetstream.StreamConfig, error) {
	info, err := natsjs.FoundAfterRefusal(ctx, js, StreamName, refusal)
	if err != nil {
		return nil, fmt.Errorf("create stream %s: %w", StreamName, err)
	}
	return &info.Config, nil
}

func reconcile(ctx context.Context, js jetstream.JetStream, actual *jetstream.StreamConfig, replicas int) error {
	update := repaired(actual, replicas)
	if before := verdictOf(actual); before.irreversible() {
		return fmt.Errorf("%s: %w", strings.Join(before.notes(), ","), errors.Join(ErrNeedsRecreate, ErrIrreversible))
	}
	if reflect.DeepEqual(&update, actual) {
		return nil
	}
	err := retrying(ctx, func(attempt context.Context) error {
		_, err := js.UpdateStream(attempt, update)
		return err
	})
	if err != nil {
		return fmt.Errorf("update stream %s: %w", StreamName, errors.Join(updateRefusal(err), err))
	}
	return readBack(ctx, js)
}

func updateRefusal(err error) error {
	if natsjs.HasCode(err, jetstream.ErrorCode(nats.JSStreamInvalidConfig)) {
		return ErrNeedsRecreate
	}
	return ErrBucketDrift
}

func readBack(ctx context.Context, js jetstream.JetStream) error {
	reread, err := readConfig(ctx, js)
	if err != nil {
		return err
	}
	if after := verdictOf(reread); after.drifted() || after.irreversible() {
		return fmt.Errorf("after update %s: %w", strings.Join(after.notes(), ","), ErrNeedsRecreate)
	}
	return nil
}

func repaired(actual *jetstream.StreamConfig, replicas int) jetstream.StreamConfig {
	update := *actual
	want := desiredConfig(max(actual.Replicas, replicas))
	verdict := checkConfig(&want, actual)
	target := reflect.ValueOf(&update).Elem()
	source := reflect.ValueOf(&want).Elem()
	copyFields(target, source, verdict.byClass[classBlocksReading])
	copyFields(target, source, verdict.byClass[classStrict])
	update.Replicas = want.Replicas
	return update
}

func copyFields(target, source reflect.Value, names []string) {
	for _, name := range names {
		target.FieldByName(name).Set(source.FieldByName(name))
	}
}

func readConfig(ctx context.Context, js jetstream.JetStream) (*jetstream.StreamConfig, error) {
	var config *jetstream.StreamConfig
	err := retrying(ctx, func(attempt context.Context) error {
		stream, err := js.Stream(attempt, StreamName)
		if err != nil {
			return err
		}
		config = &stream.CachedInfo().Config
		return nil
	})
	if natsjs.HasCode(err, jetstream.JSErrCodeStreamNotFound) {
		return nil, fmt.Errorf("stream %s: %w", StreamName, ErrBucketMissing)
	}
	if err != nil {
		return nil, fmt.Errorf("read stream %s: %w", StreamName, err)
	}
	return config, nil
}

func retrying(ctx context.Context, call func(attempt context.Context) error) error {
	return retry.Do(ctx, &retry.Policy{
		Attempt:   attemptTimeout,
		FirstWait: firstRetryWait,
		MaxWait:   lastRetryWait,
		Retryable: natsjs.Temporary,
	}, call)
}

func validReplicas(replicas int) error {
	if err := natsjs.ValidateReplicas(replicas); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	return nil
}
