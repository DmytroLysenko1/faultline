package main

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

func connLayer(
	cfg *natsConfig,
	role string,
	writes []natsunit.Write,
	clock timeSource,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *natsunit.Conns, error) {
	return natsunit.ConnLayer(new(connConfig(cfg, role, writes, clock, logger)), phases)
}

func connConfig(
	cfg *natsConfig,
	role string,
	writes []natsunit.Write,
	clock timeSource,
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

func tailLayer(
	conns *natsunit.Conns,
	streams natsjs.Topology,
	clock timeSource,
	follow func(reading *tail.Reading) error,
) (rolestack.Layer, error) {
	return natsunit.TailLayer(conns, &natsunit.TailConfig{
		Streams: streams,
		Clock:   clock,
		Follow:  follow,
	})
}
