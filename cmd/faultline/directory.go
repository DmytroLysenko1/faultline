package main

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
)

func directoryLayer(
	conns *natsunit.Conns,
	tenant string,
	apiPrefix natsjs.APIPrefix,
	roleClock rolestack.Clock,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *tokensunit.Guard) {
	return tokensunit.DirectoryLayer(conns, &tokensunit.Config{
		Tenant:    tenant,
		APIPrefix: apiPrefix,
		Clock:     roleClock,
		Logger:    logger,
	}, phases)
}
