package rolestack

import (
	"context"
	"log/slog"
)

const EventListening = "lifecycle.listening"

type Listening struct {
	Component string
	Address   string
}

func ListeningOn(component, address string) Listening {
	return Listening{
		Component: component,
		Address:   address,
	}
}

func (s *Stack) logListening(ctx context.Context, current *Layer) {
	if current.Listening == nil {
		return
	}
	for _, listening := range current.Listening() {
		logUnhidden(ctx, s.Logger, s.Clock, EventListening,
			slog.String("layer", current.Name),
			slog.String("component", listening.Component),
			slog.String("address", listening.Address),
		)
	}
}

func logUnhidden(ctx context.Context, logger *slog.Logger, clock timeSource, event string, attrs ...slog.Attr) {
	record := slog.NewRecord(clock.Now(), slog.LevelInfo, event, 0)
	record.AddAttrs(attrs...)
	if err := logger.Handler().Handle(ctx, record); err != nil {
		logger.WarnContext(ctx, event, "error", err)
	}
}
