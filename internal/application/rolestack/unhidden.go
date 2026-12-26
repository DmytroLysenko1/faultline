package rolestack

import (
	"context"
	"log/slog"
)

func logUnhidden(ctx context.Context, logger *slog.Logger, clock timeSource, event string, attrs ...slog.Attr) {
	record := slog.NewRecord(clock.Now(), slog.LevelInfo, event, 0)
	record.AddAttrs(attrs...)
	if err := logger.Handler().Handle(ctx, record); err != nil {
		logger.WarnContext(ctx, event, "error", err)
	}
}
