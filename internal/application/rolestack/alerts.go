package rolestack

import (
	"context"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

const (
	stateRaised      = "raised"
	stateCleared     = "cleared"
	reasonLowTraffic = "low_traffic"
)

func levelOf(transition *selfalert.Transition) slog.Level {
	if transition.Raised {
		return slog.LevelWarn
	}
	return slog.LevelInfo
}

func transitionAttrs(transition *selfalert.Transition) []slog.Attr {
	attrs := []slog.Attr{
		slog.String("state", stateOf(transition)),
		slog.Float64("value", transition.Reading.Value),
		slog.Float64("threshold", transition.Reading.Threshold),
		slog.Uint64("volume", transition.Reading.Volume),
	}
	if transition.LowTraffic {
		attrs = append(attrs, slog.String("reason", reasonLowTraffic))
	}
	if len(transition.Owners) > 0 {
		attrs = append(attrs, slog.Any("services", ownerNames(transition.Owners)))
	}
	return attrs
}

func stateOf(transition *selfalert.Transition) string {
	if transition.Raised {
		return stateRaised
	}
	return stateCleared
}

func ownerNames(owners []resource.ServiceRef) []string {
	names := make([]string, 0, len(owners))
	for _, owner := range owners {
		names = append(names, owner.Namespace+"/"+owner.Name)
	}
	return names
}

func logTransitions(ctx context.Context, logger *slog.Logger, transitions []selfalert.Transition) {
	for index := range transitions {
		transition := &transitions[index]
		logger.LogAttrs(ctx, levelOf(transition), transition.Event, transitionAttrs(transition)...)
	}
}

func alertsGroup(alerts []selfalert.Alert) slog.Attr {
	attrs := make([]any, 0, len(alerts))
	for _, alert := range alerts {
		attrs = append(attrs, slog.Bool(alert.Event, alert.Raised))
	}
	return slog.Group("alerts", attrs...)
}
