package otlp

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/throttle"
)

type httpRefusalKind int

const (
	refusedPathNotFound httpRefusalKind = iota
	refusedMethodNotAllowed
	refusedUnsupportedMediaType
	refusedUnsupportedEncoding
	refusedBodyTooLarge
	refusedBadGzip
	httpRefusalCount
)

type httpRefusalNames [httpRefusalCount]string

func (k httpRefusalKind) String() string {
	return httpRefusalNames{
		refusedPathNotFound:         "path_not_found",
		refusedMethodNotAllowed:     "method_not_allowed",
		refusedUnsupportedMediaType: "unsupported_media_type",
		refusedUnsupportedEncoding:  "unsupported_encoding",
		refusedBodyTooLarge:         "body_too_large",
		refusedBadGzip:              "bad_gzip",
	}[k]
}

type httpEvents struct {
	events   *events
	refused  [httpRefusalCount]atomic.Uint64
	refusals [httpRefusalCount]*throttle.Throttle
}

func newHTTPEvents(shared *events, options Options) *httpEvents {
	created := &httpEvents{
		events: shared,
	}
	for kind := range httpRefusalCount {
		created.refusals[kind] = throttle.New(LogInterval, options.Clock)
	}
	return created
}

func (h *httpEvents) counts() map[string]uint64 {
	counted := make(map[string]uint64, httpRefusalCount)
	for kind := range httpRefusalCount {
		counted[kind.String()] = h.refused[kind].Load()
	}
	return counted
}

type httpReporter func(h *httpEvents, ctx context.Context, id credential.ID, err error)

func refusedAs(kind httpRefusalKind) httpReporter {
	return func(h *httpEvents, ctx context.Context, id credential.ID, _ error) {
		h.refuse(ctx, kind, id)
	}
}

func (h *httpEvents) refuse(ctx context.Context, kind httpRefusalKind, id credential.ID) {
	h.refused[kind].Add(1)
	suppressed, admitted := h.refusals[kind].Admit(0)
	if !admitted {
		return
	}
	h.events.logger.LogAttrs(ctx, slog.LevelWarn, "otlp.http.refused", withTrace(ctx,
		slog.String("reason", kind.String()),
		slog.String("token_id", string(id)),
		slog.String("peer", peerOf(ctx)),
		slog.Int64("suppressed_requests", suppressed.Events),
	)...)
}

func (h *httpEvents) bodyInterrupted(ctx context.Context, _ credential.ID, err error) {
	h.events.interrupted(ctx, err)
}

func (*httpEvents) alreadyLogged(context.Context, credential.ID, error) {}
