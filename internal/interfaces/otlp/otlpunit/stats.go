package otlpunit

import (
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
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

func ingestGroup(stats ingest.Stats) slog.Attr {
	return slog.Group("ingest",
		slog.Int64("accepted_spans", stats.AcceptedSpans),
		slog.Int64("rejected_spans", stats.RejectedSpans),
		slog.Int64("overloaded_responses", stats.OverloadedResponses),
		slog.Int64("too_large_responses", stats.TooLargeResponses),
	)
}

func admissionGroup(stats admission.Stats) slog.Attr {
	return slog.Group("admission",
		slog.Int("in_use", stats.InUse),
		slog.Int("active_tokens", stats.ActiveTokens),
		slog.Uint64("admitted", stats.Admitted),
		slog.Group("rejected",
			slog.Uint64("share", stats.Rejected[admission.ReasonShare]),
			slog.Uint64("slots", stats.Rejected[admission.ReasonSlots]),
			slog.Uint64("rate", stats.Rejected[admission.ReasonRate]),
		),
		slog.Uint64("too_slow", stats.TooSlow),
	)
}

func connectionsGroup(stats connlimit.Stats) slog.Attr {
	return slog.Group("connections",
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
