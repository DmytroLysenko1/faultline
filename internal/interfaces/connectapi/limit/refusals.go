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

var ErrDependencyMissing = errors.New("clock or logger of the api refusals is missing")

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

type clock interface {
	Now() time.Time
}

type Stats struct {
	Refused [ReasonCount]uint64
}

type Refusals struct {
	Logger *slog.Logger
	Retry  *connect.ErrorDetail
	counts [ReasonCount]atomic.Uint64
	busy   [ReasonCount]*throttle.Throttle
	failed *throttle.Throttle
}

func NewRefusals(clock clock, logger *slog.Logger) (*Refusals, error) {
	if clock == nil || logger == nil {
		return nil, ErrDependencyMissing
	}
	retry, err := connect.NewErrorDetail(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(RetryDelay),
	})
	if err != nil {
		return nil, fmt.Errorf("build retry info: %w", err)
	}
	refusals := &Refusals{
		Logger: logger,
		Retry:  retry,
		failed: throttle.New(LogInterval, clock),
	}
	for reason := range ReasonCount {
		refusals.busy[reason] = throttle.New(LogInterval, clock)
	}
	return refusals, nil
}

func (r *Refusals) Refuse(ctx context.Context, reason Reason, procedure string, cause error) error {
	r.counts[reason].Add(1)
	r.warn(ctx, r.busy[reason], "api.busy", procedure, slog.String("reason", reason.String()))
	failure := connect.NewError(connect.CodeResourceExhausted, cause)
	failure.AddDetail(r.Retry)
	return failure
}

func (r *Refusals) WriteFailed(ctx context.Context, procedure string, err error) {
	r.warn(ctx, r.failed, "api.reject_write_failed", procedure, slog.Any("error", err))
}

func (r *Refusals) warn(ctx context.Context, lines *throttle.Throttle, event, procedure string, cause slog.Attr) {
	lines.Log(ctx, r.Logger, slog.LevelWarn, event, func(suppressed throttle.Suppressed) []slog.Attr {
		return []slog.Attr{cause, slog.String("procedure", procedure), suppressed.Requests()}
	})
}

func (r *Refusals) Stats() Stats {
	var stats Stats
	for reason := range ReasonCount {
		stats.Refused[reason] = r.counts[reason].Load()
	}
	return stats
}
