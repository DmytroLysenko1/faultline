package conntest

import (
	"log/slog"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

func ConnOnly(
	tb testing.TB,
	options *natsjs.ConnOptions,
	life *rolestack.Lifecycle,
	logger *slog.Logger,
) *rolestack.Stack {
	tb.Helper()
	dialed := *options
	dialed.Logger = logger
	conn, _, err := natsunit.ConnLayer(&natsunit.ConnConfig{
		NATS:   dialed,
		Role:   rights.ProcessorName,
		Writes: natsunit.PartitionWrites(),
		Logger: logger,
	}, life)
	if err != nil {
		tb.Fatalf("ConnLayer: %v", err)
	}
	return &rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}
}
