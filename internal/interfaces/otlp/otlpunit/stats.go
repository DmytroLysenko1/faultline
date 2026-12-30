package otlpunit

import (
	"log/slog"
	"maps"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
)

const (
	groupConnections     = "connections"
	groupHTTPConnections = "http_connections"
)

func authGroup(gate otlp.TapStats, auth ingestauth.Stats, tokens slog.Attr) slog.Attr {
	return slog.Group("auth",
		slog.Uint64("accepted", auth.Accepted),
		slog.Uint64("missing", gate.Missing),
		slog.Uint64("header", gate.Header),
		slog.Uint64("failed", gate.Failed),
		rejectedGroup(auth.Rejected[:]),
		slog.Uint64("stale_rejections", auth.StaleRejections),
		slog.Float64("age_seconds", auth.Age.Seconds()),
		tokens,
	)
}

func rejectedGroup(rejected []uint64) slog.Attr {
	attrs := make([]any, 0, len(rejected))
	for reason, count := range rejected {
		attrs = append(attrs, slog.Uint64(ingestauth.Reason(reason).String(), count))
	}
	return slog.Group("rejected", attrs...)
}

func ingestGroup(stats ingest.Stats, received otlp.IngestStats) slog.Attr {
	return slog.Group("ingest",
		slog.Int64("accepted_spans", stats.AcceptedSpans),
		slog.Int64("rejected_spans", stats.RejectedSpans),
		slog.Int64("overloaded_responses", stats.OverloadedResponses),
		slog.Int64("too_large_responses", stats.TooLargeResponses),
		slog.Int64("empty_requests", stats.EmptyRequests),
		slog.Uint64("undecodable_requests", received.Undecodable),
	)
}

func admissionGroup(stats admission.Stats) slog.Attr {
	return slog.Group("admission",
		slog.Int("in_use", stats.InUse),
		slog.Int("active_tokens", stats.ActiveTokens),
		slog.Uint64("admitted", stats.Admitted),
		notAdmittedGroup(stats),
		slog.Uint64("too_slow", stats.TooSlow),
	)
}

func notAdmittedGroup(stats admission.Stats) slog.Attr {
	attrs := make([]any, 0, len(stats.Rejected))
	for reason := range admission.ReasonCount {
		attrs = append(attrs, slog.Uint64(reason.String(), stats.Rejected[reason]))
	}
	return slog.Group("rejected", attrs...)
}

func connectionsGroup(name string, stats connlimit.Stats) slog.Attr {
	return slog.Group(name,
		slog.Int("open", stats.Open),
		slog.Uint64("accepted", stats.Accepted),
		slog.Uint64("evicted_unauthenticated", stats.EvictedUnauthenticated),
		slog.Uint64("evicted_lapsed", stats.EvictedLapsed),
		slog.Uint64("evicted_over_share", stats.EvictedOverShare),
		slog.Uint64("refused", stats.Refused),
		slog.Uint64("refused_unreleased", stats.RefusedUnreleased),
		slog.Int("unreleased", stats.Unreleased),
	)
}

func failuresGroup(stats otlp.IngestStats) slog.Attr {
	return slog.Group("failures",
		slog.Uint64("server_errors", stats.ServerErrors),
		slog.Uint64("panics", stats.Panics),
		slog.Uint64("interrupted", stats.Interrupted),
	)
}

func httpGroup(stats otlp.IngestStats) slog.Attr {
	refused := make([]any, 0, len(stats.Refused))
	for _, kind := range slices.Sorted(maps.Keys(stats.Refused)) {
		refused = append(refused, slog.Uint64(kind, stats.Refused[kind]))
	}
	return slog.Group("otlp_http", slog.Group("refused", refused...))
}
