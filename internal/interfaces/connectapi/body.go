package connectapi

import (
	"log/slog"
	"net/http"
	"time"
)

const GraphBodyTimeout = ReadHeaderTimeout

type timeSource interface {
	Now() time.Time
}

type promptBody struct {
	Next   http.Handler
	Clock  timeSource
	Logger *slog.Logger
}

func (b *promptBody) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if request.Body != http.NoBody {
		b.hurry(response, request)
	}
	b.Next.ServeHTTP(response, request)
}

func (b *promptBody) hurry(response http.ResponseWriter, request *http.Request) {
	deadline := b.Clock.Now().Add(GraphBodyTimeout)
	if err := http.NewResponseController(response).SetReadDeadline(deadline); err != nil {
		b.Logger.WarnContext(request.Context(), "api.body_deadline_failed", slog.String("error", err.Error()))
	}
}
