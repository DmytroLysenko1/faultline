package main

import (
	"context"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/provision"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	commandProvision = "provision"

	provisionEpoch uint64 = 0
)

func provisionCommand(current *process) int {
	setup, err := loadProcessorRequiring(current, clock.System{}, envNATSInboxPrefix)
	if err != nil {
		return fail(current.Stderr, err)
	}
	signalCtx, stopSignals := signalNotify(context.Background())
	defer stopSignals()
	logger := roleLogger(current.Stderr, slog.LevelInfo)
	code, refusal := provision.Run(signalCtx, provisionConfig(&setup.NATS, &setup.Partition, setup.Clock, logger))
	return exitWith(current.Stderr, code, refusal)
}

func provisionConfig(
	nats *natsConfig,
	cfg *partition.Options,
	roleClock rolestack.Clock,
	logger *slog.Logger,
) *provision.Config {
	return &provision.Config{
		NATS:       nats.connOptions(roleClock, logger),
		Topology:   cfg.Streams,
		Checkpoint: cfg.Checkpoint(provisionEpoch),
		Lease:      cfg.Lease(logger),
		Logger:     logger,
	}
}
