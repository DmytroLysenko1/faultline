package natsjstest

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	streamWrongLastSequence jetstream.ErrorCode = 10071
	streamSubjectInProcess  jetstream.ErrorCode = 10164
)

const (
	SettleWithin = 30 * time.Second
	settlePoll   = 50 * time.Millisecond
	askWithin    = 2 * time.Second
)

var (
	errNoStreamLeader = errors.New("stream has no leader yet")
	errProbeStored    = errors.New("the stream stored a probe it had to refuse")
)

func Eventually(tb testing.TB, what string, ready func(ctx context.Context) error) {
	tb.Helper()
	deadline := time.Now().Add(SettleWithin)
	for {
		err := ask(tb, ready)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("%s not ready after %s: %v", what, SettleWithin, err)
		}
		time.Sleep(settlePoll)
	}
}

func ask(tb testing.TB, ready func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(tb.Context(), askWithin)
	defer cancel()
	return ready(ctx)
}

func AwaitStreamLeader(tb testing.TB, js jetstream.JetStream, name string) {
	tb.Helper()
	Eventually(tb, "a leader of stream "+name, func(ctx context.Context) error {
		stream, err := js.Stream(ctx, name)
		if err != nil {
			return err
		}
		if cluster := stream.CachedInfo().Cluster; cluster != nil && cluster.Leader == "" {
			return errNoStreamLeader
		}
		return nil
	})
}

func AwaitStreamServes(tb testing.TB, js jetstream.JetStream, subject string) {
	tb.Helper()
	Eventually(tb, "a stream answering on "+subject, func(ctx context.Context) error {
		_, err := js.Publish(ctx, subject, nil, jetstream.WithExpectLastSequence(math.MaxUint64))
		return refusedByTheStream(err)
	})
}

func refusedByTheStream(err error) error {
	if err == nil {
		return errProbeStored
	}
	if refusedWith(err, streamWrongLastSequence) {
		return nil
	}
	return err
}

func WhileSubjectInProcess(ctx context.Context, write func() error) error {
	for {
		err := write()
		if !refusedWith(err, streamSubjectInProcess) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(settlePoll):
		}
	}
}

func refusedWith(err error, code jetstream.ErrorCode) bool {
	refusal, ok := errors.AsType[*jetstream.APIError](err)
	return ok && refusal.ErrorCode == code
}
