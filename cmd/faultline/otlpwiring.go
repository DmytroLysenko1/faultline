package main

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
)

type journalSource interface {
	Opened() *journal.Journal
}

func otlpLayer(
	cfg *Config,
	limits ingestConfig,
	journals journalSource,
	auth otlpunit.AuthSource,
	roleClock rolestack.Clock,
	logger *slog.Logger,
) rolestack.Layer {
	return otlpunit.Layer(&otlpunit.Config{
		Address:           cfg.OTLPAddr,
		RequestsPerSecond: limits.RequestsPerSecond,
		MaxConnections:    limits.MaxConnections,
		Certificate:       limits.Certificate,
		MaxGrants:         tokens.MaxGrants,
		Rules:             cfg.RouteRules,
		Journal:           journal.SpanSource(journals.Opened),
		Clock:             roleClock,
		Logger:            logger,
	}, auth)
}
