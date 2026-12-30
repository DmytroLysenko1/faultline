package recovery

import (
	"context"
	"log/slog"
	"net/http"
	"reflect"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

type timeSource interface {
	Now() time.Time
}

type linesByType struct {
	clock timeSource
	lock  sync.Mutex
	lines map[reflect.Type]*throttle.Throttle
}

func newLinesByType(clock timeSource) *linesByType {
	return &linesByType{
		clock: clock,
		lines: map[reflect.Type]*throttle.Throttle{},
	}
}

func (l *linesByType) of(recovered any) *throttle.Throttle {
	panicType := reflect.TypeOf(recovered)
	l.lock.Lock()
	defer l.lock.Unlock()
	lines := l.lines[panicType]
	if lines == nil {
		lines = throttle.New(limit.LogInterval, l.clock)
		l.lines[panicType] = lines
	}
	return lines
}

func Handler(
	unserved *limit.Unserved,
	clock timeSource,
	logger *slog.Logger,
) func(context.Context, connect.Spec, http.Header, any) error {
	lines := newLinesByType(clock)
	return func(ctx context.Context, spec connect.Spec, _ http.Header, recovered any) error {
		unserved.Panicked()
		lines.of(recovered).Log(ctx, logger, slog.LevelError, "api.panic", func(suppressed throttle.Suppressed) []slog.Attr {
			caught := recovery.Recovered(recovered)
			return []slog.Attr{
				slog.String("procedure", spec.Procedure),
				slog.String("type", caught.Type),
				slog.String("stack", string(caught.Stack)),
				suppressed.Requests(),
			}
		})
		return connect.NewError(connect.CodeInternal, graphservice.ErrInternal)
	}
}
