package graphservice

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphmap"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

var ErrInternal = errors.New("internal error")

type Cause uint8

const (
	CauseNoGraph Cause = iota
	CauseDanglingEdge
	CauseOther
	CauseCount
)

func (c Cause) String() string {
	switch c {
	case CauseNoGraph:
		return "no_graph"
	case CauseDanglingEdge:
		return "dangling_edge"
	default:
		return "other"
	}
}

func causeOf(err error) Cause {
	switch {
	case errors.Is(err, query.ErrNoGraph):
		return CauseNoGraph
	case errors.Is(err, graphmap.ErrDanglingEdge):
		return CauseDanglingEdge
	default:
		return CauseOther
	}
}

type graphQuery interface {
	Execute(ctx context.Context) (*topology.Snapshot, error)
}

type timeSource interface {
	Now() time.Time
}

type Handler struct {
	Query    graphQuery
	Failures [CauseCount]*throttle.Throttle
	Logger   *slog.Logger
	failed   [CauseCount]atomic.Uint64
}

func NewHandler(graphs graphQuery, clock timeSource, logger *slog.Logger) *Handler {
	handler := &Handler{
		Query:  graphs,
		Logger: logger,
	}
	for cause := range CauseCount {
		handler.Failures[cause] = throttle.New(limit.LogInterval, clock)
	}
	return handler
}

func (h *Handler) GetGraph(
	ctx context.Context,
	_ *connect.Request[faultlinev1.GetGraphRequest],
) (*connect.Response[faultlinev1.GetGraphResponse], error) {
	snapshot, err := h.Query.Execute(ctx)
	if err != nil {
		return nil, h.connectError(ctx, err)
	}
	if err := reserve(ctx, len(snapshot.Nodes), len(snapshot.Edges)); err != nil {
		return nil, h.connectError(ctx, err)
	}
	graph, err := graphmap.Graph(snapshot)
	if err != nil {
		return nil, h.connectError(ctx, err)
	}
	return connect.NewResponse(&faultlinev1.GetGraphResponse{
		Graph: graph,
	}), nil
}

func (h *Handler) connectError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrBusy):
		return err
	case errors.Is(err, ErrTooLarge):
		return connect.NewError(connect.CodeFailedPrecondition, ErrTooLarge)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	default:
		h.fail(ctx, err)
		return connect.NewError(connect.CodeInternal, ErrInternal)
	}
}

func (h *Handler) FailureGroup() slog.Attr {
	failed := make([]any, 0, len(h.failed))
	for cause := range CauseCount {
		failed = append(failed, slog.Uint64(cause.String(), h.failed[cause].Load()))
	}
	return slog.Group("failed", failed...)
}

func (h *Handler) fail(ctx context.Context, err error) {
	cause := causeOf(err)
	h.failed[cause].Add(1)
	h.Failures[cause].Log(ctx, h.Logger, slog.LevelError, "api.get_graph_failed",
		func(suppressed throttle.Suppressed) []slog.Attr {
			return []slog.Attr{slog.String("cause", cause.String()), slog.Any("error", err), suppressed.Requests()}
		})
}
