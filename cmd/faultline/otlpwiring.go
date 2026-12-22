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
		Address:            cfg.OTLPAddr,
		HTTPAddress:        cfg.OTLPHTTPAddr,
		RequestsPerSecond:  limits.RequestsPerSecond,
		MaxConnections:     limits.MaxConnections,
		HTTPMaxConnections: limits.HTTPMaxConnections,
		TLSCertFile:        limits.TLS.CertFile,
		TLSKeyFile:         limits.TLS.KeyFile,
		MaxGrants:          tokens.MaxGrants,
		Rules:              cfg.RouteRules,
		Journal:            journal.SpanSource(opened),
		Clock:              roleClock,
		Logger:             logger,
	}, auth)
}

func otlpProbes(cfg *Config) []netaddr.Listener {
	listen := &otlp.Listen{
		Address:     cfg.OTLPAddr,
		HTTPAddress: cfg.OTLPHTTPAddr,
	}
	return listen.Listeners()
}
