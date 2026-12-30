package otlp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/throttle"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

const (
	reasonTooHeavy     = "too_heavy"
	reasonTooDeep      = "too_deep"
	reasonMalformed    = "malformed"
	reasonUnclassified = "unclassified"

	reasonSecondMessage = "second_message"
	reasonUnreadable    = "unreadable"

	eventDecodeRejected = "otlp.export.decode_rejected"

	handshakeFailurePrefix = "http: TLS handshake error"
)

type panicKind int

const (
	panicRead panicKind = iota
	panicExecute
	panicBatch
	panicHandler
	panicKindCount
)

type panicKindNames [panicKindCount]string

func (k panicKind) String() string {
	return panicKindNames{
		panicRead:    "read",
		panicExecute: "execute",
		panicBatch:   "batch",
		panicHandler: "handler",
	}[k]
}

type events struct {
	logger        *slog.Logger
	rejected      *throttle.Throttle
	overloads     *throttle.Throttle
	rejections    *throttle.Throttle
	outages       *throttle.Throttle
	oversized     *throttle.Throttle
	failures      *throttle.Throttle
	admissions    [admission.ReasonCount]*throttle.Throttle
	slowBodies    *throttle.Throttle
	servers       *throttle.Throttle
	handshakes    *throttle.Throttle
	panics        [panicKindCount]*throttle.Throttle
	panicCount    atomic.Uint64
	serverErrors  atomic.Uint64
	interruptions atomic.Uint64
	undecodable   atomic.Uint64
	fatal         chan struct{}
	fatalOnce     sync.Once
}

func newEvents(options Options) *events {
	shared := &events{
		logger:     options.Logger,
		rejected:   throttle.New(LogInterval, options.Clock),
		overloads:  throttle.New(LogInterval, options.Clock),
		rejections: throttle.New(LogInterval, options.Clock),
		outages:    throttle.New(LogInterval, options.Clock),
		oversized:  throttle.New(LogInterval, options.Clock),
		failures:   throttle.New(LogInterval, options.Clock),
		slowBodies: throttle.New(LogInterval, options.Clock),
		servers:    throttle.New(LogInterval, options.Clock),
		handshakes: throttle.New(LogInterval, options.Clock),
		fatal:      make(chan struct{}),
	}
	for reason := range admission.ReasonCount {
		shared.admissions[reason] = throttle.New(LogInterval, options.Clock)
	}
	for kind := range panicKindCount {
		shared.panics[kind] = throttle.New(LogInterval, options.Clock)
	}
	return shared
}

func (e *events) panicked(ctx context.Context, kind panicKind, caught *recovery.PanicError) {
	e.panicCount.Add(1)
	suppressed, admitted := e.panics[kind].Admit(0)
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelError, "otlp.panic", withTrace(ctx,
		slog.String("kind", kind.String()),
		slog.String("type", caught.Type),
		slog.String("stack", string(caught.Stack)),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) handlerPanicked(ctx context.Context, recovered any) {
	e.panicked(ctx, panicHandler, recovery.Recovered(recovered))
}

func (*events) alreadyLogged(_ context.Context, _ error) {}

func (e *events) executePanicked() {
	e.fatalOnce.Do(func() {
		close(e.fatal)
	})
}

func (e *events) panicOutcome() error {
	select {
	case <-e.fatal:
		return ErrExecutePanicked
	default:
		return nil
	}
}

func (e *events) admissionRejected(ctx context.Context, _ credential.ID, err error) {
	rejection, classified := errors.AsType[admission.RejectionError](err)
	if !classified {
		e.internal(ctx, err)
		return
	}
	suppressed, admitted := e.admissions[rejection.Reason].Admit(0)
	if !admitted {
		return
	}
	attributes := rejectionAttributes(ctx, rejection, suppressed.Events)
	e.logger.LogAttrs(ctx, slog.LevelWarn, "otlp.admission.rejected", withTrace(ctx, attributes...)...)
}

func rejectionAttributes(ctx context.Context, rejection admission.RejectionError, suppressed int64) []slog.Attr {
	return slices.Concat([]slog.Attr{
		slog.String("reason", rejection.Reason.String()),
		slog.String("token_id", string(rejection.TokenID)),
		slog.String("peer", peerOf(ctx)),
		slog.Int64("suppressed_requests", suppressed),
	}, topHolderAttributes(rejection))
}

func topHolderAttributes(rejection admission.RejectionError) []slog.Attr {
	if rejection.TopHolderID == "" {
		return nil
	}
	return []slog.Attr{
		slog.String("top_holder_id", string(rejection.TopHolderID)),
		slog.Int("top_holder_held", rejection.TopHolderHeld),
	}
}

func (e *events) bodyTooSlow(ctx context.Context, id credential.ID, _ error) {
	suppressed, admitted := e.slowBodies.Admit(0)
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelWarn, "otlp.export.too_slow", withTrace(ctx,
		slog.String("token_id", string(id)),
		slog.String("peer", peerOf(ctx)),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) admissionFailed(ctx context.Context, _ credential.ID, err error) {
	e.internal(ctx, err)
}

func (e *events) accepted(ctx context.Context, result ingest.AcceptResult) {
	if result.Rejected == 0 {
		return
	}
	suppressed, admitted := e.rejected.Admit(int64(result.Rejected))
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelWarn, "otlp.export.rejected", withTrace(ctx,
		slog.Int("rejected_spans", result.Rejected),
		slog.String("reason", firstReason(result.Reasons)),
		slog.Int64("suppressed_requests", suppressed.Events),
		slog.Int64("suppressed_spans", suppressed.Weight),
	)...)
}

func (e *events) overloaded(ctx context.Context, _ error) {
	suppressed, admitted := e.overloads.Admit(0)
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelWarn, "otlp.export.overloaded", withTrace(ctx,
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) tooLarge(ctx context.Context, err error) {
	e.throttled(ctx, e.oversized, slog.LevelWarn, "otlp.export.too_large", err)
}

func (e *events) internal(ctx context.Context, err error) {
	e.throttled(ctx, e.failures, slog.LevelError, "otlp.export.failed", err)
}

func (e *events) throttled(
	ctx context.Context,
	gate *throttle.Throttle,
	level slog.Level,
	message string,
	err error,
) {
	suppressed, admitted := gate.Admit(0)
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, level, message, withTrace(ctx,
		slog.Any("error", err),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) unavailable(ctx context.Context, err error) {
	suppressed, admitted := e.outages.Admit(0)
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelError, "otlp.export.unavailable", withTrace(ctx,
		slog.Any("error", err),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) Write(written []byte) (int, error) {
	e.serverErrors.Add(1)
	line := string(bytes.TrimSpace(written))
	kind := e.serverLineKindOf(line)
	suppressed, admitted := kind.gate.Admit(0)
	if !admitted {
		return len(written), nil
	}
	e.logger.LogAttrs(context.Background(), kind.level, "otlp.http.server.failed",
		slog.String("error", line),
		slog.Int64("suppressed_lines", suppressed.Events),
	)
	return len(written), nil
}

type serverLineKind struct {
	gate  *throttle.Throttle
	level slog.Level
}

func (e *events) serverLineKindOf(line string) serverLineKind {
	if strings.HasPrefix(line, handshakeFailurePrefix) {
		return serverLineKind{
			gate:  e.handshakes,
			level: slog.LevelWarn,
		}
	}
	return serverLineKind{
		gate:  e.servers,
		level: slog.LevelError,
	}
}

func (e *events) interrupted(ctx context.Context, err error) {
	e.interruptions.Add(1)
	if !e.logger.Enabled(ctx, slog.LevelDebug) {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelDebug, "otlp.export.interrupted", withTrace(ctx, slog.Any("error", err))...)
}

func (e *events) undecoded() (suppressed throttle.Suppressed, admitted bool) {
	e.undecodable.Add(1)
	return e.rejections.Admit(0)
}

func (e *events) bodyRefused(ctx context.Context, id credential.ID, answered answeredError) {
	if answered.refusal == "" {
		return
	}
	suppressed, admitted := e.undecoded()
	if !admitted {
		return
	}
	e.logger.LogAttrs(ctx, slog.LevelWarn, eventDecodeRejected, withTrace(ctx,
		slog.String("reason", answered.refusal),
		slog.Any("error", answered.error),
		slog.String("token_id", string(id)),
		slog.String("peer", peerOf(ctx)),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (e *events) decodeRejected(rejected decodelimit.Rejection) {
	suppressed, admitted := e.undecoded()
	if !admitted {
		return
	}
	attributes := []any{
		slog.String("reason", decodeReason(rejected.Class)),
		slog.Any("error", rejected.Cause),
		slog.Int64("suppressed_requests", suppressed.Events),
	}
	if errors.Is(rejected.Class, decodelimit.ErrTooHeavy) {
		attributes = append(attributes, slog.Int64("weight", rejected.Weight), slog.Int64("limit", MaxDecodedBytes))
	}
	e.logger.Warn(eventDecodeRejected, attributes...)
}

func decodeReason(class error) string {
	switch {
	case errors.Is(class, decodelimit.ErrTooHeavy):
		return reasonTooHeavy
	case errors.Is(class, decodelimit.ErrTooDeep):
		return reasonTooDeep
	case errors.Is(class, decodelimit.ErrMalformed):
		return reasonMalformed
	}
	return reasonUnclassified
}

func firstReason(reasons []string) string {
	if len(reasons) == 0 {
		return ""
	}
	return reasons[0]
}

func withTrace(ctx context.Context, attributes ...slog.Attr) []slog.Attr {
	if traceID, found := traceIDFrom(ctx); found {
		return append(attributes, slog.String("trace_id", traceID))
	}
	return attributes
}
