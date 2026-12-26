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
