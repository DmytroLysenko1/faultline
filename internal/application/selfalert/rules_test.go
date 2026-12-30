package selfalert_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
)

type report struct {
	at          time.Duration
	lag         time.Duration
	offered     uint64
	reassigned  uint64
	lateDropped uint64
	owners      int
	dropped     uint64
	bad         bool
	epochs      uint64
	revokes     uint64
}

func (r *report) sample() *selfalert.Sample {
	now := start.Add(r.at)
	return &selfalert.Sample{
		Now: now,
		Graph: &selfalert.Graph{
			Watermark:          now.Add(-r.lag),
			WatermarkKnown:     true,
			OwnersOverLimit:    r.owners,
			Owners:             crowd(r.owners),
			SeriesLimitReached: r.bad,
			Counted: selfalert.Totals{
				Offered:        r.offered,
				Reassigned:     r.reassigned,
				LateDropped:    r.lateDropped,
				DroppedSamples: r.dropped,
			},
		},
		Tokens: &selfalert.Tokens{
			Stale: r.bad,
		},
		TokenBucket: &selfalert.TokenBucket{
			RevokeBlocked: r.bad,
			Drifted:       r.bad,
		},
		TokenEpoch: &selfalert.TokenEpoch{
			Regressed: r.bad,
			Changes:   r.epochs,
		},
		TokenGrants: &selfalert.TokenGrants{
			MassRevokes: r.revokes,
		},
		Writes: &selfalert.Writes{
			ProbeStale: r.bad,
		},
		WriteRights: &selfalert.WriteRights{
			NotDenied: r.bad,
		},
	}
}

func recordedReports() []report {
	return []report{
		{
			lag:         60 * time.Second,
			offered:     2_000,
			reassigned:  20,
			lateDropped: 20,
		},
		{
			at:          30 * time.Second,
			lag:         61 * time.Second,
			offered:     4_000,
			reassigned:  60,
			lateDropped: 80,
			owners:      1,
			dropped:     5,
			bad:         true,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          60 * time.Second,
			lag:         91 * time.Second,
			offered:     6_000,
			reassigned:  75,
			lateDropped: 140,
			owners:      3,
			dropped:     5,
			bad:         true,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          90 * time.Second,
			lag:         121 * time.Second,
			offered:     8_000,
			reassigned:  75,
			lateDropped: 140,
			owners:      2,
			dropped:     5,
			bad:         true,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          120 * time.Second,
			lag:         60 * time.Second,
			offered:     10_000,
			reassigned:  75,
			lateDropped: 140,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          150 * time.Second,
			lag:         10 * time.Second,
			offered:     12_000,
			reassigned:  75,
			lateDropped: 140,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          180 * time.Second,
			lag:         10 * time.Second,
			offered:     13_000,
			reassigned:  75,
			lateDropped: 151,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          210 * time.Second,
			lag:         10 * time.Second,
			offered:     13_000,
			reassigned:  75,
			lateDropped: 151,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          240 * time.Second,
			lag:         10 * time.Second,
			offered:     13_999,
			reassigned:  75,
			lateDropped: 251,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          time.Hour,
			lag:         10 * time.Second,
			offered:     15_000,
			reassigned:  75,
			lateDropped: 251,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
		{
			at:          time.Hour + 30*time.Second,
			lag:         10 * time.Second,
			offered:     17_000,
			reassigned:  75,
			lateDropped: 251,
			dropped:     5,
			epochs:      1,
			revokes:     1,
		},
	}
}

func lineOf(at time.Duration, transition *selfalert.Transition) string {
	return fmt.Sprintf("%s %s raised=%t low_traffic=%t value=%g threshold=%g volume=%d owners=%d", at, transition.Event,
		transition.Raised, transition.LowTraffic, transition.Reading.Value, transition.Reading.Threshold,
		transition.Reading.Volume, len(transition.Owners))
}

func TestTheFourteenAlertsKeepTheirLines(t *testing.T) {
	evaluator := selfalert.NewEvaluator(slices.Concat(
		selfalert.GraphRules(lagThreshold), selfalert.TokenRules(), selfalert.WriteRules(),
	))
	var got []string
	for _, seen := range recordedReports() {
		for _, transition := range evaluator.Evaluate(seen.sample()) {
			got = append(got, lineOf(seen.at, &transition))
		}
	}
	want := []string{
		"30s windows.clock_skew_ratio_high raised=true low_traffic=false value=0.02 threshold=0.01 volume=2000 owners=0",
		"30s windows.late_drop_ratio_high raised=true low_traffic=false value=0.03 threshold=0.01 volume=2000 owners=0",
		"30s windows.cardinality_limit_reached raised=true low_traffic=false value=1 threshold=0 volume=0 owners=1",
		"30s windows.series_limit_reached raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s windows.sketch_budget_exhausted raised=true low_traffic=false value=5 threshold=0 volume=0 owners=0",
		"30s auth.token_directory_stale raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s auth.token_sequence_regressed raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s auth.token_revoke_blocked raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s auth.token_bucket_drift raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s auth.token_epoch_changed raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s auth.token_mass_revoke raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s nats.write_not_denied raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"30s nats.write_probe_stale raised=true low_traffic=false value=1 threshold=0 volume=0 owners=0",
		"1m0s windows.cardinality_limit_reached raised=true low_traffic=false value=3 threshold=0 volume=0 owners=3",
		"1m30s windows.watermark_lag_high raised=true low_traffic=false value=121 threshold=60 volume=0 owners=0",
		"1m30s windows.sketch_budget_exhausted raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m0s windows.clock_skew_ratio_high raised=false low_traffic=false value=0 threshold=0.01 volume=2000 owners=0",
		"2m0s windows.late_drop_ratio_high raised=false low_traffic=false value=0 threshold=0.01 volume=2000 owners=0",
		"2m30s windows.watermark_lag_high raised=false low_traffic=false value=10 threshold=60 volume=0 owners=0",
		"2m30s windows.cardinality_limit_reached raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s windows.series_limit_reached raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s auth.token_directory_stale raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s auth.token_sequence_regressed raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s auth.token_revoke_blocked raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s auth.token_bucket_drift raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s nats.write_not_denied raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"2m30s nats.write_probe_stale raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"3m0s windows.late_drop_ratio_high raised=true low_traffic=false value=0.011 threshold=0.01 volume=1000 owners=0",
		"4m0s windows.late_drop_ratio_high raised=false low_traffic=true value=0.1001001001001001 threshold=0.01 volume=999 owners=0",
		"1h0m30s auth.token_epoch_changed raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
		"1h0m30s auth.token_mass_revoke raised=false low_traffic=false value=0 threshold=0 volume=0 owners=0",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("lines recorded on the base (-want +got):\n%s", diff)
	}
}

func TestPairingEvictionsRaiseTheirOwnAlerts(t *testing.T) {
	tests := []struct {
		name string
		args selfalert.Totals
		want string
	}{
		{
			name: "spans evicted before their pair came",
			args: selfalert.Totals{
				PairingEvicted: 1,
			},
			want: "pairing.saturated",
		},
		{
			name: "marks of finished pairs evicted before their time",
			args: selfalert.Totals{
				TombstonesEvicted: 1,
			},
			want: "pairing.tombstones_evicting",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evicted := counted(tt.args)
			got := replay([]selfalert.Sample{counted(selfalert.Totals{}), evicted, evicted, evicted})
			want := [][]outcome{nil, raised(tt.want), nil, cleared(tt.want, false)}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("transitions per report (-want +got):\n%s", diff)
			}
		})
	}
}

func TestServicesAndCallsLeftOutOfAFullGraphRaiseOneAlert(t *testing.T) {
	leftOut := counted(selfalert.Totals{
		LeftOutOfGraph: 1,
	})

	got := replay([]selfalert.Sample{counted(selfalert.Totals{}), leftOut, leftOut, leftOut})

	want := [][]outcome{nil, raised("graph.limit_reached"), nil, cleared("graph.limit_reached", false)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestLatencySamplesMergedForLackOfMemoryRaiseTheSketchAlert(t *testing.T) {
	tests := []struct {
		name string
		args selfalert.Totals
	}{
		{
			name: "merged samples alone",
			args: selfalert.Totals{
				CollapsedAdds: 1,
			},
		},
		{
			name: "as many merged as dropped samples",
			args: selfalert.Totals{
				CollapsedAdds:  1,
				DroppedSamples: 1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			short := counted(tt.args)

			got := replay([]selfalert.Sample{counted(selfalert.Totals{}), short, short, short})

			want := [][]outcome{
				nil,
				raised("windows.sketch_budget_exhausted"),
				nil,
				cleared("windows.sketch_budget_exhausted", false),
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("transitions per report (-want +got):\n%s", diff)
			}
		})
	}
}
