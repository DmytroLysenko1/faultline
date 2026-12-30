package recovery

import (
	"context"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

func Handler(logger *slog.Logger) func(context.Context, connect.Spec, http.Header, any) error {
	return func(ctx context.Context, spec connect.Spec, _ http.Header, recovered any) error {
		caught := recovery.Recovered(recovered)
		logger.ErrorContext(ctx, "api.panic",
			slog.String("procedure", spec.Procedure),
			slog.String("type", caught.Type),
			slog.String("stack", string(caught.Stack)),
		)
		return connect.NewError(connect.CodeInternal, graphservice.ErrInternal)
	}
}
