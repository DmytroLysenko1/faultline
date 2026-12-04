package otlptest

import (
	"context"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
)

type DiscardJournal struct{}

func (DiscardJournal) Append(context.Context, []span.Span) error {
	return nil
}
