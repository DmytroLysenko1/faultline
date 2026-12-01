package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

const (
	commandProvision      = "provision"
	eventShrunkBelowUsage = "provision.shrunk_below_usage"
	eventUsedAboveWant    = "provision.used_above_want"
	eventProvisionTimeout = "provision.timed_out"

	provisionBudget time.Duration = 2 * time.Minute
)

var (
	errCannotCreateStreams = errors.New("these creds cannot create streams — use the provisioner creds")
	errProvisionTimedOut   = errors.New("provision ran out of its budget")
)

type provisionHolder struct{}

func (provisionHolder) Valid() bool {
	return true
}

func provisionCommand(current *process) int {
	return provisionWithin(current, provisionBudget)
}

func provisionWithin(current *process, budget time.Duration) int {
	setup, err := loadProcessor(current)
	if err != nil {
		return fail(current.Stderr, err)
	}
	signalCtx, stopSignals := signalNotify(context.Background())
	defer stopSignals()
	ctx, cancel := context.WithTimeoutCause(signalCtx, budget, errProvisionTimedOut)
	defer cancel()
	logger := roleLogger(current.Stderr, slog.LevelInfo)
	err = provisionAll(ctx, &setup, logger)
	if err == nil {
		return exitOK
	}
	return provisionFailure(ctx, current.Stderr, logger, err, setup.NATS.InboxPrefix)
}

func provisionAll(ctx context.Context, setup *processorSetup, logger *slog.Logger) error {
	options := setup.NATS.connOptions(logger)
	dialCtx, cancel := context.WithTimeout(ctx, dialBudget(options))
	defer cancel()
	conn, err := natsjs.Dial(dialCtx, options)
	if err != nil {
		return timedOut(ctx, fmt.Errorf("connect to NATS: %w", errors.Join(err, ctx.Err())))
	}
	err = timedOut(ctx, provisionOver(ctx, conn, &setup.Partition, logger))
	return errors.Join(err, closeConn(ctx, conn))
}

func timedOut(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) && errors.Is(context.Cause(ctx), errProvisionTimedOut) {
		return fmt.Errorf("%w: %w", errProvisionTimedOut, err)
	}
	return err
}

func closeConn(ctx context.Context, conn connCloser) error {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), connCloseBudget)
	defer cancel()
	return conn.Close(closeCtx)
}

func provisionOver(ctx context.Context, conn *natsjs.Conn, cfg *partitionConfig, logger *slog.Logger) error {
	if err := checkProvisioner(ctx, conn); err != nil {
		return err
	}
	if err := provisionStreams(ctx, conn, cfg.Streams, logger); err != nil {
		return err
	}
	if err := provisionCheckpoints(ctx, conn, cfg, logger); err != nil {
		return err
	}
	return lease.Provision(ctx, conn, leaseOptions(cfg, logger))
}

func checkProvisioner(ctx context.Context, conn *natsjs.Conn) error {
	probeCtx, cancel := context.WithTimeout(ctx, natsjs.ProbeBudget)
	defer cancel()
	_, err := natsjs.ProbeLink(probeCtx, conn.Control, natsjs.StreamCreateGuard)
	if errors.Is(err, natsjs.ErrWriteNotDenied) {
		return nil
	}
	if err == nil {
		return errCannotCreateStreams
	}
	return fmt.Errorf("probe stream creation: %w", errors.Join(err, ctx.Err()))
}

func provisionStreams(ctx context.Context, conn *natsjs.Conn, topology natsjs.Topology, logger *slog.Logger) error {
	if err := conn.EnsureTopology(ctx, topology, provisionHolder{}); err != nil {
		return err
	}
	shrunk, err := conn.OverUsed(ctx, topology)
	warnDrifts(ctx, logger, eventShrunkBelowUsage, shrunk)
	return err
}

func provisionCheckpoints(ctx context.Context, conn *natsjs.Conn, cfg *partitionConfig, logger *slog.Logger) error {
	for partition := range cfg.Streams.Partitions {
		options := checkpointOptions(cfg, 0)
		options.Partition = uint16(partition)
		overused, err := checkpoint.Provision(ctx, conn, options)
		if err != nil {
			return err
		}
		warnDrifts(ctx, logger, eventUsedAboveWant, overused)
	}
	return nil
}

func provisionFailure(ctx context.Context, stderr io.Writer, logger *slog.Logger, err error, prefix string) int {
	if errors.Is(err, natsjs.ErrInboxPrefixDenied) {
		logger.ErrorContext(ctx, eventInboxPrefixDenied, "prefix", prefix, "hint", hintInboxPrefixDenied, "error", err.Error())
		return exitConfig
	}
	if errors.Is(err, errCannotCreateStreams) {
		return fail(stderr, err)
	}
	if drifted(err) {
		logger.LogAttrs(ctx, slog.LevelError, eventTopologyDrift, driftAttrs(err)...)
		return exitConfig
	}
	if errors.Is(err, errProvisionTimedOut) {
		logger.ErrorContext(ctx, eventProvisionTimeout, "error", err.Error())
		return exitFailure
	}
	return failWith(stderr, err.Error(), exitFailure)
}
