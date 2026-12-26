package natsexit

import (
	"context"
	"errors"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const eventLinkCut = "nats.closed_by_force"

func WarnCut(ctx context.Context, logger *slog.Logger, closing error) error {
	forced, found := errors.AsType[*natsjs.CutError](closing)
	if !found {
		return closing
	}
	for _, link := range forced.Links {
		logger.WarnContext(ctx, eventLinkCut, "connection", link.Role, "reason", link.Cause())
	}
	return nil
}
