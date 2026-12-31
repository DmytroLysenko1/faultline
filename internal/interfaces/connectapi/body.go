package connectapi

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

const GraphBodyTimeout = ReadHeaderTimeout

type timeSource interface {
	Now() time.Time
}

type promptBody struct {
	Next     http.Handler
	Clock    timeSource
	Logger   *slog.Logger
	Failures *throttle.Throttle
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
		b.logFailure(request, err)
	}
}

func (b *promptBody) logFailure(request *http.Request, err error) {
	b.Failures.Log(request.Context(), b.Logger, slog.LevelWarn, "api.body_deadline_failed",
		func(suppressed throttle.Suppressed) []slog.Attr {
			return []slog.Attr{
				slog.String("procedure", request.URL.Path),
				slog.Any("error", err),
				suppressed.Requests(),
			}
		})
}
