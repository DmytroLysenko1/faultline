package main

import (
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/profiling"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

func profilingLayers(
	cfg *Config,
	otlpListeners []netaddr.Listener,
	clock timeSource,
	logger *slog.Logger,
) ([]rolestack.Layer, error) {
	return profiling.Layers(&profiling.Config{
		Address: cfg.PprofAddr,
		Others: slices.Concat(otlpListeners, []netaddr.Listener{
			{
				Field:   apiunit.FieldAddress,
				Address: cfg.APIAddr,
			},
		}),
		Clock:  clock,
		Logger: logger,
	})
}
