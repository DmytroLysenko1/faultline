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
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	commandProvision      = "provision"
	eventShrunkBelowUsage = "provision.shrunk_below_usage"
	eventUsedAboveWant    = "provision.used_above_want"
	eventProvisionTimeout = "provision.timed_out"

	provisionBudget time.Duration = 2 * time.Minute

	hintUseProvisioner = "use the provisioner creds"
)

var (
	errProvisionTimedOut = errors.New("provision ran out of its budget")
)

func provisionCommand(current *process) int {
	return provisionWithin(current, provisionBudget)
}

func provisionWithin(current *process, budget time.Duration) int {
	setup, err := loadProcessorRequiring(current, envNATSInboxPrefix)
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
	return provisionFailure(ctx, current.Stderr, logger, err)
}

func provisionAll(ctx context.Context, setup *processorSetup, logger *slog.Logger) error {
	conn, err := natsjs.DialChecked(ctx, setup.NATS.connOptions(logger), rights.ProvisionerGuards)
	if err != nil {
		return timedOut(ctx, err)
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
	if err := natsjs.CheckStreamCreate(ctx, conn.Control); err != nil {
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

func provisionStreams(ctx context.Context, conn *natsjs.Conn, topology natsjs.Topology, logger *slog.Logger) error {
	if err := conn.EnsureTopology(ctx, topology); err != nil {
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

func provisionFailure(ctx context.Context, stderr io.Writer, logger *slog.Logger, err error) int {
	if outcome, found := natsOutcome(commandProvision, err); found {
		logOutcome(ctx, logger, &outcome)
		return outcome.code
	}
	if errors.Is(err, natsjs.ErrStreamCreateDenied) {
		return failWith(stderr, err.Error()+" — "+hintUseProvisioner, exitConfig)
	}
	if errors.Is(err, errProvisionTimedOut) {
		logger.ErrorContext(ctx, eventProvisionTimeout, "error", err.Error())
		return exitFailure
	}
	return failWith(stderr, err.Error(), exitFailure)
}
