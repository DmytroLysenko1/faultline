package main

import (
	"context"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/provision"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const commandProvision = "provision"

func provisionCommand(current *process) int {
	commandClock := clock.System{}
	setup, err := loadProcessorRequiring(current, commandClock, envNATSInboxPrefix)
	if err != nil {
		return fail(current.Stderr, fieldRefusal(err))
	}
	signalCtx, stopSignals := current.Notify(context.Background())
	defer stopSignals()
	logger := roleLogger(current.Stderr, setup.Config.LogLevel)
	rolestack.LogVersion(signalCtx, logger, commandClock, loadVersion(current))
	code, refusal := provision.Run(signalCtx, provisionConfig(&setup.NATS, &setup.Partition, logger))
	return exitWith(current.Stderr, code, refusal)
}

func provisionConfig(
	nats *natsConfig,
	cfg *partition.Options,
	logger *slog.Logger,
) *provision.Config {
	return &provision.Config{
		NATS:           nats.Settings,
		InboxPrefixEnv: envNATSInboxPrefix,
		Topology:       cfg.Streams,
		Checkpoint:     cfg.ProvisionCheckpoint(),
		Lease:          cfg.Lease(logger),
		SizeAdvice:     membudget.Advice(partition.SmallerStreams(), fieldEnv().rename),
		Logger:         logger,
	}
}
