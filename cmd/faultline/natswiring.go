package main

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

func connLayer(
	cfg *natsConfig,
	role string,
	writes []natsunit.Write,
	clock rolestack.Clock,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *natsunit.Conns, error) {
	config := connConfig(cfg, role, writes, clock, logger)
	return natsunit.ConnLayer(&config, phases)
}

func connConfig(
	cfg *natsConfig,
	role string,
	writes []natsunit.Write,
	clock rolestack.Clock,
	logger *slog.Logger,
) natsunit.ConnConfig {
	return natsunit.ConnConfig{
		NATS:           cfg.Settings,
		InboxPrefixEnv: envNATSInboxPrefix,
		Clock:          clock,
		Role:           role,
		Writes:         writes,
		Logger:         logger,
	}
}

func journalLayer(
	conns *natsunit.Conns,
	options *journal.Options,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *natsunit.Journals, error) {
	return natsunit.JournalLayer(conns, &natsunit.JournalConfig{
		Options:      *options,
		RequestSlots: otlp.RequestSlots,
		Logger:       logger,
	}, phases)
}
