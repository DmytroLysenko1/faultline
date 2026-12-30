package limit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

const (
	RetryDelay  = time.Second
	LogInterval = 10 * time.Second
)

var ErrDependencyMissing = errors.New("clock or logger of the unserved api requests is missing")

type Reason uint8

const (
	ReasonSlots Reason = iota
	ReasonResponseBudget
	ReasonCount
)

func (r Reason) String() string {
	switch r {
	case ReasonSlots:
		return "slots"
	case ReasonResponseBudget:
		return "response_budget"
	default:
		return "unknown"
	}
}

type Stage uint8

const (
	StageBody Stage = iota
	StageGraph
	StageAnswer
	StageCount
)

func (s Stage) String() string {
	switch s {
	case StageBody:
		return "body"
	case StageGraph:
		return "graph"
	case StageAnswer:
		return "answer"
	default:
		return "unknown"
	}
}

type clock interface {
	Now() time.Time
}

type Stats struct {
	Refused          [ReasonCount]uint64
	DeadlineExceeded [StageCount]uint64
	Panics           uint64
}

func (s Stats) Groups() []any {
	refused := make([]any, 0, len(s.Refused))
	for reason := range ReasonCount {
		refused = append(refused, slog.Uint64(reason.String(), s.Refused[reason]))
	}
	missed := make([]any, 0, len(s.DeadlineExceeded))
	for stage := range StageCount {
		missed = append(missed, slog.Uint64(stage.String(), s.DeadlineExceeded[stage]))
	}
	return []any{
		slog.Group("refused", refused...),
		slog.Group("deadline_exceeded", missed...),
		slog.Uint64("panics", s.Panics),
	}
}

type tally struct {
	count atomic.Uint64
	lines *throttle.Throttle
}

func tallies(kinds int, clock clock) []tally {
	counted := make([]tally, kinds)
	for kind := range counted {
		counted[kind].lines = throttle.New(LogInterval, clock)
	}
	return counted
}

type Unserved struct {
	Logger    *slog.Logger
	Retry     *connect.ErrorDetail
	refused   []tally
	overdue   []tally
	unwritten *throttle.Throttle
	panics    atomic.Uint64
}

func NewUnserved(clock clock, logger *slog.Logger) (*Unserved, error) {
	if clock == nil || logger == nil {
		return nil, ErrDependencyMissing
	}
	retry, err := connect.NewErrorDetail(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(RetryDelay),
	})
	if err != nil {
		return nil, fmt.Errorf("build retry info: %w", err)
	}
	return &Unserved{
		Logger:    logger,
		Retry:     retry,
		refused:   tallies(int(ReasonCount), clock),
		overdue:   tallies(int(StageCount), clock),
		unwritten: throttle.New(LogInterval, clock),
	}, nil
}

func (u *Unserved) Refuse(ctx context.Context, reason Reason, procedure string, cause error) error {
	refused := &u.refused[reason]
	refused.count.Add(1)
	u.warn(ctx, refused.lines, "api.busy", procedure, slog.String("reason", reason.String()))
	failure := connect.NewError(connect.CodeResourceExhausted, cause)
	failure.AddDetail(u.Retry)
	return failure
}

func (u *Unserved) DeadlineExceeded(ctx context.Context, stage Stage, procedure string) {
	overdue := &u.overdue[stage]
	overdue.count.Add(1)
	u.warn(ctx, overdue.lines, "api.deadline_exceeded", procedure, slog.String("stage", stage.String()))
}

func (u *Unserved) Panicked() {
	u.panics.Add(1)
}

func (u *Unserved) RefusalNotWritten(ctx context.Context, procedure string, err error) {
	u.warn(ctx, u.unwritten, "api.reject_write_failed", procedure, slog.Any("error", err))
}

func (u *Unserved) warn(ctx context.Context, lines *throttle.Throttle, event, procedure string, cause slog.Attr) {
	lines.Log(ctx, u.Logger, slog.LevelWarn, event, func(suppressed throttle.Suppressed) []slog.Attr {
		return []slog.Attr{cause, slog.String("procedure", procedure), suppressed.Requests()}
	})
}

func (u *Unserved) Stats() Stats {
	var stats Stats
	for reason := range ReasonCount {
		stats.Refused[reason] = u.refused[reason].count.Load()
	}
	for stage := range StageCount {
		stats.DeadlineExceeded[stage] = u.overdue[stage].count.Load()
	}
	stats.Panics = u.panics.Load()
	return stats
}
