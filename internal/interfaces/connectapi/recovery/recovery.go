package recovery

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

var ErrPanic = errors.New("internal error")

func Handler(logger *slog.Logger) func(context.Context, connect.Spec, http.Header, any) error {
	return func(ctx context.Context, spec connect.Spec, _ http.Header, recovered any) error {
		caught := recovery.Recovered(recovered)
		logger.ErrorContext(ctx, "api.panic",
			slog.String("procedure", spec.Procedure),
			slog.String("type", caught.Type),
			slog.String("stack", string(caught.Stack)),
		)
		return connect.NewError(connect.CodeInternal, ErrPanic)
	}
}
