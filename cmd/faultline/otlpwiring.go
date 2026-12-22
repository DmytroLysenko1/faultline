package main

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

func otlpLayer(
	cfg *Config,
	limits ingestConfig,
	opened func() *journal.Journal,
	auth otlpunit.AuthSource,
	roleClock timeSource,
	logger *slog.Logger,
) (rolestack.Layer, error) {
	return otlpunit.Layer(&otlpunit.Config{
		Address:           cfg.OTLPAddr,
		RequestsPerSecond: limits.RequestsPerSecond,
		MaxConnections:    limits.MaxConnections,
		TLSCertFile:       limits.TLS.CertFile,
		TLSKeyFile:        limits.TLS.KeyFile,
		MaxGrants:         tokens.MaxGrants,
		Rules:             cfg.RouteRules,
		Journal:           journal.SpanSource(opened),
		Clock:             roleClock,
		Logger:            logger,
	}, auth)
}

func otlpProbes(cfg *Config) []netaddr.Listener {
	return []netaddr.Listener{
		{
			Field:   otlp.FieldAddress,
			Address: cfg.OTLPAddr,
		},
	}
}
