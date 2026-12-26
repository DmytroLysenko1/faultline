package rolestack

import (
	"context"
	"log/slog"
	"net"
)

const EventListening = "lifecycle.listening"

type Listening struct {
	Component string
	Address   string
}

func ListeningOn(component string, listener net.Listener) []Listening {
	return []Listening{
		{
			Component: component,
			Address:   listener.Addr().String(),
		},
	}
}

func (s *Stack) logListening(ctx context.Context, current *Layer) {
	if current.Listening == nil {
		return
	}
	for _, listening := range current.Listening() {
		s.logUnhidden(ctx, EventListening,
			slog.String("layer", current.Name),
			slog.String("component", listening.Component),
			slog.String("address", listening.Address),
		)
	}
}

func (s *Stack) logUnhidden(ctx context.Context, event string, attrs ...slog.Attr) {
	record := slog.NewRecord(s.Clock.Now(), slog.LevelInfo, event, 0)
	record.AddAttrs(attrs...)
	if err := s.Logger.Handler().Handle(ctx, record); err != nil {
		s.Logger.WarnContext(ctx, event, "error", err)
	}
}
