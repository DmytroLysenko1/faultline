package otlpunit

import (
	"log/slog"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

func TestTheAdmissionGroupNamesEveryCounter(t *testing.T) {
	stats := admission.Stats{
		InUse:        1,
		ActiveTokens: 2,
		Admitted:     3,
		Rejected: [admission.ReasonCount]uint64{
			admission.ReasonShare: 4,
			admission.ReasonSlots: 5,
			admission.ReasonRate:  6,
		},
		TooSlow: 7,
	}
	want := map[string]any{
		"in_use":        int64(1),
		"active_tokens": int64(2),
		"admitted":      uint64(3),
		"rejected": map[string]any{
			"share": uint64(4),
			"slots": uint64(5),
			"rate":  uint64(6),
		},
		"too_slow": uint64(7),
	}
	difftest.Assert(t, "admission group", want, logtest.AttrValues(admissionGroup(stats).Value.Group()))
}

func TestTheConnectionsGroupNamesEveryCounter(t *testing.T) {
	stats := connlimit.Stats{
		Open:                   1,
		Accepted:               2,
		EvictedUnauthenticated: 3,
		EvictedLapsed:          4,
		EvictedOverShare:       5,
		Refused:                6,
		RefusedUnreleased:      7,
		Unreleased:             8,
	}
	want := map[string]any{
		"open":                    int64(1),
		"accepted":                uint64(2),
		"evicted_unauthenticated": uint64(3),
		"evicted_lapsed":          uint64(4),
		"evicted_over_share":      uint64(5),
		"refused":                 uint64(6),
		"refused_unreleased":      uint64(7),
		"unreleased":              int64(8),
	}
	difftest.Assert(t, "connections group", want, logtest.AttrValues(connectionsGroup(groupConnections, stats).Value.Group()))
}

func TestTheOTLPConnectionsContributionFollowsTheLimit(t *testing.T) {
	tests := []struct {
		name string
		args int
		want int64
	}{
		{
			name: "one connection",
			args: 1,
			want: 14_761_984,
		},
		{
			name: "the limit of all",
			args: 4,
			want: 21_299_200,
		},
		{
			name: "the limit of the ingester",
			args: 64,
			want: 152_043_520,
		},
		{
			name: "the highest limit",
			args: 1024,
			want: 2_243_952_640,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := map[string]int64{}
			for _, part := range contributionsOf(&Config{
				MaxConnections: tt.args,
			}) {
				got[part.Name] = part.Bytes
			}
			difftest.Assert(t, contributionConnections, tt.want, got[contributionConnections])
		})
	}
}

func TestContributionsCountHTTPConnections(t *testing.T) {
	tests := []struct {
		name string
		args int
		want int64
	}{
		{
			name: "the limit of all",
			args: 4,
			want: 3_792_992,
		},
		{
			name: "the limit of the ingester",
			args: 64,
			want: 60_687_872,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parts := contributionsOf(&Config{
				HTTPAddress:        porttest.LoopbackAddress(),
				MaxConnections:     1,
				HTTPMaxConnections: tt.args,
			})
			difftest.Assert(t, "last contribution", membudget.Contribution{
				Name:  contributionHTTPConnections,
				Bytes: tt.want,
				Remedies: []membudget.Remedy{
					membudget.LowerTo(otlp.FieldHTTPMaxConnections, membudget.Share{
						Bytes: tt.want,
						Least: 948_248,
						Unit: size.Unit{
							Bytes: 948_248,
						},
					}),
				},
			}, parts[len(parts)-1])
		})
	}
}

func TestTheAuthGroupNamesEveryCounter(t *testing.T) {
	gate := otlp.TapStats{
		Missing: 1,
		Header:  2,
		Failed:  3,
	}
	auth := ingestauth.Stats{
		Accepted: 4,
		Rejected: [ingestauth.ReasonCount]uint64{
			ingestauth.ReasonMalformed: 5,
			ingestauth.ReasonUnknown:   6,
			ingestauth.ReasonMismatch:  7,
			ingestauth.ReasonTenant:    8,
		},
		StaleRejections: 9,
		Age:             1500 * time.Millisecond,
	}
	tokens := slog.Group("tokens", slog.Int("grants", 10))
	want := map[string]any{
		"accepted": uint64(4),
		"missing":  uint64(1),
		"header":   uint64(2),
		"failed":   uint64(3),
		"rejected": map[string]any{
			"malformed": uint64(5),
			"unknown":   uint64(6),
			"mismatch":  uint64(7),
			"tenant":    uint64(8),
		},
		"stale_rejections": uint64(9),
		"age_seconds":      1.5,
		"tokens": map[string]any{
			"grants": int64(10),
		},
	}
	difftest.Assert(t, "auth group", want, logtest.AttrValues(authGroup(gate, auth, tokens).Value.Group()))
}

func TestTheIngestGroupNamesEveryCounter(t *testing.T) {
	stats := ingest.Stats{
		AcceptedSpans:       1,
		RejectedSpans:       2,
		OverloadedResponses: 3,
		TooLargeResponses:   4,
		EmptyRequests:       5,
	}
	received := otlp.IngestStats{
		Undecodable: 6,
	}
	want := map[string]any{
		"accepted_spans":       int64(1),
		"rejected_spans":       int64(2),
		"overloaded_responses": int64(3),
		"too_large_responses":  int64(4),
		"empty_requests":       int64(5),
		"undecodable_requests": uint64(6),
	}
	difftest.Assert(t, "ingest group", want, logtest.AttrValues(ingestGroup(stats, received).Value.Group()))
}

func TestTheFailuresGroupNamesEveryCounter(t *testing.T) {
	stats := otlp.IngestStats{
		ServerErrors: 1,
		Panics:       2,
		Interrupted:  3,
	}
	want := map[string]any{
		"server_errors": uint64(1),
		"panics":        uint64(2),
		"interrupted":   uint64(3),
	}
	difftest.Assert(t, "failures group", want, logtest.AttrValues(failuresGroup(stats).Value.Group()))
}

func TestTheHTTPGroupListsRefusalsByName(t *testing.T) {
	stats := otlp.IngestStats{
		Refused: map[string]uint64{
			"path_not_found": 1,
			"bad_gzip":       2,
			"body_too_large": 3,
		},
	}
	want := slog.Group("otlp_http", slog.Group("refused",
		slog.Uint64("bad_gzip", 2),
		slog.Uint64("body_too_large", 3),
		slog.Uint64("path_not_found", 1),
	))
	difftest.Assert(t, "http group", want.String(), httpGroup(stats).String())
}
