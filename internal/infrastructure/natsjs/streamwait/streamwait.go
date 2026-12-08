package streamwait

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

type timeSource interface {
	Now() time.Time
}

type phaseLog interface {
	Transition(next rolestack.State, reason string)
}

const Hint rolestack.WaitHint = "run faultline provision"

const (
	ReasonStreamsNotReady      = "streams_not_ready"
	ReasonJetStreamUnavailable = "jetstream_unavailable"
)

const (
	EventStreamNotes = "nats.stream_notes"

	eventWaitPrefix = "nats."

	verifyBudget = 2 * time.Second
	verifyPause  = time.Second
)

func Await(
	ctx context.Context,
	waits rolestack.WaitLog,
	wait *rolestack.StreamWait,
	verify func(ctx context.Context) (natsjs.Verification, error),
) error {
	for {
		verified, err := verify(ctx)
		if err == nil {
			LogDrifts(ctx, waits.Logger, EventStreamNotes, verified.Notes)
			return nil
		}
		if err := Waited(ctx, waits, wait, verified, err); err != nil {
			return err
		}
	}
}

type ProvisionWait struct {
	Waits rolestack.WaitLog
	Wait  *rolestack.StreamWait
}

func NewProvisionWait(waits rolestack.WaitLog) *ProvisionWait {
	return &ProvisionWait{
		Waits: waits,
		Wait:  rolestack.NewStreamWait(Hint),
	}
}

func AwaitProvisioned(
	ctx context.Context,
	waits rolestack.WaitLog,
	conn *natsjs.Conn,
	topology natsjs.Topology,
	opens ...func(ctx context.Context) error,
) error {
	return NewProvisionWait(waits).Await(ctx, conn, topology, opens...)
}

func (p *ProvisionWait) Await(
	ctx context.Context,
	conn *natsjs.Conn,
	topology natsjs.Topology,
	opens ...func(ctx context.Context) error,
) error {
	return Await(ctx, p.Waits, p.Wait, func(ctx context.Context) (natsjs.Verification, error) {
		return verifyThenOpen(ctx, conn, topology, opens)
	})
}

func (p *ProvisionWait) Waited(ctx context.Context, err error) (bool, error) {
	if !NotProvisioned(err) {
		return false, err
	}
	return true, Waited(ctx, p.Waits, p.Wait, natsjs.Verification{}, err)
}

func verifyThenOpen(
	ctx context.Context,
	conn *natsjs.Conn,
	topology natsjs.Topology,
	opens []func(ctx context.Context) error,
) (natsjs.Verification, error) {
	verified, err := Verify(ctx, conn, topology)
	if err != nil {
		return verified, err
	}
	for _, open := range opens {
		if err := Bounded(ctx, open); err != nil {
			return verified, err
		}
	}
	return verified, nil
}

func Waited(
	ctx context.Context,
	waits rolestack.WaitLog,
	wait *rolestack.StreamWait,
	verified natsjs.Verification,
	err error,
) error {
	return Retried(ctx, waits, wait, err, func(err error) (string, bool) {
		return streamWaitOf(verified, err)
	}, verifyPause)
}

func Retried(
	ctx context.Context,
	waits rolestack.WaitLog,
	wait *rolestack.StreamWait,
	err error,
	reasonOf func(err error) (string, bool),
	pause time.Duration,
) error {
	reason, waiting := reasonOf(err)
	if !waiting {
		return err
	}
	waits.Keep(ctx, wait, reason, err)
	return retry.Sleep(ctx, pause)
}

func Verify(ctx context.Context, conn *natsjs.Conn, topology natsjs.Topology) (natsjs.Verification, error) {
	verifyCtx, cancel := context.WithTimeout(ctx, verifyBudget)
	defer cancel()
	return conn.VerifyTopology(verifyCtx, topology)
}

func Bounded(ctx context.Context, step func(ctx context.Context) error) error {
	return retry.Attempt(ctx, verifyBudget, step)
}

func Waits(phases phaseLog, logger *slog.Logger, wallClock timeSource) rolestack.WaitLog {
	return rolestack.WaitLog{
		State:  rolestack.StateWaitingStreams,
		Prefix: eventWaitPrefix,
		Phases: phases,
		Logger: logger,
		Clock:  wallClock,
	}
}

func LogDrifts(ctx context.Context, logger *slog.Logger, event string, drifts []natsjs.Drift) {
	for _, drift := range drifts {
		logger.LogAttrs(ctx, slog.LevelWarn, event, driftFields(drift)...)
	}
}

func driftFields(drift natsjs.Drift) []slog.Attr {
	fields := []slog.Attr{
		slog.String("diff", drift.String()),
		slog.String("bucket", drift.Stream),
		slog.String("want", drift.Want),
		slog.String(drift.Field, drift.Got),
	}
	if drift.Ratio > 0 {
		return append(fields, slog.Float64("ratio", drift.Ratio))
	}
	return fields
}

func streamWaitOf(verified natsjs.Verification, err error) (string, bool) {
	if errors.Is(err, natsjs.ErrStreamDrift) && verified.RepairedByProvision() {
		return ReasonStreamsNotReady, true
	}
	if NotProvisioned(err) {
		return ReasonStreamsNotReady, true
	}
	if natsjs.Temporary(err) {
		return ReasonJetStreamUnavailable, true
	}
	return "", false
}

func NotProvisioned(err error) bool {
	return errors.Is(err, checkpoint.ErrNotProvisioned) ||
		errors.Is(err, lease.ErrNotProvisioned)
}
