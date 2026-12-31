package selfalert_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

const (
	lagThreshold = time.Minute
	behind       = 2 * time.Minute
	staleAfter   = 90 * time.Second
	unreadAfter  = time.Minute

	specRaiseRatio      = 0.01
	specLagRaiseReports = 3
)

var start = time.Date(2026, time.November, 11, 12, 0, 0, 0, time.UTC)

type outcome struct {
	Event      string
	Raised     bool
	LowTraffic bool
}

func everyRule() []selfalert.Rule {
	return slices.Concat(
		selfalert.GraphRules(lagThreshold), selfalert.TokenRules(), selfalert.WriteRules(), selfalert.FeedRules(),
		selfalert.CheckpointRules(staleAfter), selfalert.StreamRules(), selfalert.ReadRules(unreadAfter),
	)
}

func replay(samples []selfalert.Sample) [][]outcome {
	evaluator := selfalert.NewEvaluator(everyRule())
	steps := make([][]outcome, 0, len(samples))
	for index := range samples {
		var step []outcome
		for _, transition := range evaluator.Evaluate(&samples[index]) {
			step = append(step, outcome{
				Event:      transition.Event,
				Raised:     transition.Raised,
				LowTraffic: transition.LowTraffic,
			})
		}
		steps = append(steps, step)
	}
	return steps
}

func counted(totals selfalert.Totals) selfalert.Sample {
	return selfalert.Sample{
		Graph: &selfalert.Graph{
			Counted: totals,
		},
	}
}

func skew(offered, reassigned uint64) selfalert.Sample {
	return counted(selfalert.Totals{
		Offered:    offered,
		Reassigned: reassigned,
	})
}

func lagged(lag time.Duration) selfalert.Sample {
	return selfalert.Sample{
		Now: start.Add(lag),
		Graph: &selfalert.Graph{
			Watermark:      start,
			WatermarkKnown: true,
		},
	}
}

func owners(count int) selfalert.Sample {
	return selfalert.Sample{
		Graph: &selfalert.Graph{
			OwnersOverLimit: count,
		},
	}
}

func raised(event string) []outcome {
	return []outcome{
		{
			Event:  event,
			Raised: true,
		},
	}
}

func cleared(event string, lowTraffic bool) []outcome {
	return []outcome{
		{
			Event:      event,
			LowTraffic: lowTraffic,
		},
	}
}

func TestRatioAlertsNeedAThousandEventsAndClearAfterTwoQuietReports(t *testing.T) {
	tests := []struct {
		Name string
		Args []selfalert.Sample
		Want [][]outcome
	}{
		{
			Name: "999 events at 50 percent do not raise",
			Args: []selfalert.Sample{
				skew(999, 500),
			},
			Want: [][]outcome{nil},
		},
		{
			Name: "1000 events above 1 percent raise",
			Args: []selfalert.Sample{
				skew(1_000, 11),
			},
			Want: [][]outcome{raised(selfalert.ClockSkewRatioHigh)},
		},
		{
			Name: "exactly 1 percent does not raise",
			Args: []selfalert.Sample{
				skew(1_000, 10),
			},
			Want: [][]outcome{nil},
		},
		{
			Name: "a clean report alone does not clear, the second one does",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(2_000, 20),
				skew(3_000, 20),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				cleared(selfalert.ClockSkewRatioHigh, false),
			},
		},
		{
			Name: "between 0.5 and 1 percent holds the alert",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(2_000, 27),
				skew(3_000, 34),
				skew(4_000, 41),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				nil,
				nil,
			},
		},
		{
			Name: "no traffic for two reports clears with the low traffic reason",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(1_000, 20),
				skew(1_000, 20),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				cleared(selfalert.ClockSkewRatioHigh, true),
			},
		},
		{
			Name: "a quiet pause shorter than two reports keeps the alert",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(1_000, 20),
				skew(2_000, 40),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				nil,
			},
		},
		{
			Name: "a stalled pipeline that repeats its snapshot clears with the low traffic reason",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(1_000, 20),
				skew(1_000, 20),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				cleared(selfalert.ClockSkewRatioHigh, true),
			},
		},
		{
			Name: "a report between the thresholds breaks the run of clean reports",
			Args: []selfalert.Sample{
				skew(1_000, 20),
				skew(2_000, 20),
				skew(3_000, 27),
				skew(4_000, 27),
			},
			Want: [][]outcome{
				raised(selfalert.ClockSkewRatioHigh),
				nil,
				nil,
				nil,
			},
		},
		{
			Name: "counters that start over count from zero instead of wrapping",
			Args: []selfalert.Sample{
				skew(50_000, 100),
				skew(1_000, 5),
			},
			Want: [][]outcome{nil, nil},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, replay(tt.Args)); diff != "" {
				t.Errorf("transitions per report (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLateDropsRaiseTheirOwnAlert(t *testing.T) {
	got := replay([]selfalert.Sample{
		counted(selfalert.Totals{
			Offered:     2_000,
			LateDropped: 30,
		}),
	})
	if diff := cmp.Diff([][]outcome{raised(selfalert.LateDropRatioHigh)}, got); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestWatermarkLagRaisesAfterThreeReportsAndClearsAfterTwo(t *testing.T) {
	got := replay([]selfalert.Sample{
		lagged(behind),
		lagged(behind),
		lagged(behind),
		lagged(time.Second),
		lagged(time.Second),
	})
	want := [][]outcome{
		nil,
		nil,
		raised(selfalert.WatermarkLagHigh),
		nil,
		cleared(selfalert.WatermarkLagHigh, false),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestAGrowingSetOfOwnersOverTheLimitWarnsAgain(t *testing.T) {
	got := replay([]selfalert.Sample{
		owners(1),
		owners(1),
		owners(3),
		owners(2),
		owners(0),
		owners(0),
	})
	want := [][]outcome{
		raised(selfalert.CardinalityLimitReached),
		nil,
		raised(selfalert.CardinalityLimitReached),
		nil,
		nil,
		cleared(selfalert.CardinalityLimitReached, false),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestAStalledSnapshotRaisesTheLagAlert(t *testing.T) {
	stalled := make([]selfalert.Sample, 0, specLagRaiseReports)
	for range specLagRaiseReports {
		stalled = append(stalled, lagged(behind))
	}
	want := [][]outcome{nil, nil, raised(selfalert.WatermarkLagHigh)}
	if diff := cmp.Diff(want, replay(stalled)); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestAFlappingGaugeWarnsOnce(t *testing.T) {
	samples := make([]selfalert.Sample, 0, 6)
	for report := range 6 {
		samples = append(samples, selfalert.Sample{
			Graph: &selfalert.Graph{
				SeriesLimitReached: report%2 == 0,
			},
		})
	}
	want := [][]outcome{raised(selfalert.SeriesLimitReached), nil, nil, nil, nil, nil}
	if diff := cmp.Diff(want, replay(samples)); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestDroppedSamplesRaiseOnGrowthOnly(t *testing.T) {
	dropped := counted(selfalert.Totals{
		DroppedSamples: 3,
	})
	got := replay([]selfalert.Sample{dropped, dropped, dropped})
	want := [][]outcome{
		raised(selfalert.SketchBudgetExhausted),
		nil,
		cleared(selfalert.SketchBudgetExhausted, false),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("transitions per report (-want +got):\n%s", diff)
	}
}

func TestTransitionsCarryTheDecidingValuesAndOwners(t *testing.T) {
	listed := []resource.ServiceRef{
		{
			Namespace: "shop",
			Name:      "cart",
		},
	}
	evaluator := selfalert.NewEvaluator(everyRule())
	got := evaluator.Evaluate(&selfalert.Sample{
		Graph: &selfalert.Graph{
			OwnersOverLimit: 1,
			Owners:          listed,
			Counted: selfalert.Totals{
				Offered:    4_000,
				Reassigned: 80,
			},
		},
	})
	want := []selfalert.Transition{
		{
			Event:  selfalert.ClockSkewRatioHigh,
			Raised: true,
			Reading: selfalert.Reading{
				Value:     0.02,
				Threshold: specRaiseRatio,
				Volume:    4_000,
			},
		},
		{
			Event:  selfalert.CardinalityLimitReached,
			Raised: true,
			Reading: selfalert.Reading{
				Value: 1,
			},
			Owners: listed,
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("transitions (-want +got):\n%s", diff)
	}
}

func TestAlertsReportTheCurrentStateOfEveryRule(t *testing.T) {
	evaluator := selfalert.NewEvaluator(everyRule())
	evaluator.Evaluate(&selfalert.Sample{
		Graph: &selfalert.Graph{
			SeriesLimitReached: true,
		},
		Writes: &selfalert.Writes{},
	})
	want := []string{
		"windows.clock_skew_ratio_high unknown",
		"windows.late_drop_ratio_high unknown",
		"windows.watermark_lag_high unknown",
		"windows.cardinality_limit_reached ok",
		"windows.series_limit_reached raised",
		"windows.sketch_budget_exhausted ok",
		"pairing.saturated ok",
		"pairing.tombstones_evicting ok",
		"graph.limit_reached ok",
		"auth.token_directory_stale unknown",
		"auth.token_sequence_regressed unknown",
		"auth.token_revoke_blocked unknown",
		"auth.token_bucket_drift unknown",
		"auth.token_epoch_changed unknown",
		"auth.token_mass_revoke unknown",
		"nats.write_not_denied unknown",
		"nats.write_probe_stale ok",
		"feed.lag_high unknown",
		"journal.sequence_gap unknown",
		"journal.poison_records unknown",
		"journal.heartbeat_conflict_unread unknown",
		"checkpoint.stale unknown",
		"journal.stream_near_full unknown",
		"nats.state_unread unknown",
	}
	var got []string
	for _, alert := range evaluator.Alerts() {
		got = append(got, alert.Event+" "+alert.State.String())
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("alerts (-want +got):\n%s", diff)
	}
}

type followed struct {
	States []string
	Lines  int
}

func follow(t *testing.T, event string, samples []selfalert.Sample) followed {
	t.Helper()
	evaluator := selfalert.NewEvaluator(everyRule())
	var seen followed
	for index := range samples {
		for _, transition := range evaluator.Evaluate(&samples[index]) {
			if transition.Event == event {
				seen.Lines++
			}
		}
		seen.States = append(seen.States, rolestacktest.AlertStates(t, evaluator, event)[event])
	}
	return seen
}

func gaps(records uint64) selfalert.Sample {
	return selfalert.Sample{
		Feed: &selfalert.Feed{
			GapRecords: records,
		},
	}
}

func TestMissingReadingsNeverChangeAnAlert(t *testing.T) {
	missing := selfalert.Sample{}
	unknownWatermark := selfalert.Sample{
		Graph: &selfalert.Graph{},
	}
	type args struct {
		event   string
		samples []selfalert.Sample
	}
	tests := []struct {
		name string
		args args
		want followed
	}{
		{
			name: "no reading yet",
			args: args{
				event:   selfalert.CardinalityLimitReached,
				samples: []selfalert.Sample{missing, missing},
			},
			want: followed{
				States: []string{"unknown", "unknown"},
			},
		},
		{
			name: "at threshold",
			args: args{
				event:   selfalert.WatermarkLagHigh,
				samples: []selfalert.Sample{lagged(lagThreshold), lagged(lagThreshold), lagged(lagThreshold)},
			},
			want: followed{
				States: []string{"ok", "ok", "ok"},
			},
		},
		{
			name: "just over threshold",
			args: args{
				event: selfalert.WatermarkLagHigh,
				samples: []selfalert.Sample{
					lagged(lagThreshold + time.Nanosecond),
					lagged(lagThreshold + time.Nanosecond),
					lagged(lagThreshold + time.Nanosecond),
				},
			},
			want: followed{
				States: []string{"unknown", "unknown", "raised"},
				Lines:  1,
			},
		},
		{
			name: "no data keeps raised",
			args: args{
				event:   selfalert.CardinalityLimitReached,
				samples: []selfalert.Sample{owners(1), missing, missing, missing, missing},
			},
			want: followed{
				States: []string{"raised", "raised", "raised", "raised", "raised"},
				Lines:  1,
			},
		},
		{
			name: "no data keeps the clear run",
			args: args{
				event:   selfalert.CardinalityLimitReached,
				samples: []selfalert.Sample{owners(1), owners(0), missing, owners(0)},
			},
			want: followed{
				States: []string{"raised", "raised", "raised", "ok"},
				Lines:  2,
			},
		},
		{
			name: "ok then no data",
			args: args{
				event:   selfalert.CardinalityLimitReached,
				samples: []selfalert.Sample{owners(0), missing, owners(0)},
			},
			want: followed{
				States: []string{"ok", "unknown", "ok"},
			},
		},
		{
			name: "every other report missing",
			args: args{
				event:   selfalert.WatermarkLagHigh,
				samples: []selfalert.Sample{lagged(behind), missing, lagged(behind), missing, lagged(behind)},
			},
			want: followed{
				States: []string{"unknown", "unknown", "unknown", "unknown", "raised"},
				Lines:  1,
			},
		},
		{
			name: "graph failure keeps raised",
			args: args{
				event:   selfalert.WatermarkLagHigh,
				samples: []selfalert.Sample{lagged(behind), lagged(behind), lagged(behind), missing, missing, missing},
			},
			want: followed{
				States: []string{"unknown", "unknown", "raised", "raised", "raised", "raised"},
				Lines:  1,
			},
		},
		{
			name: "an unknown watermark is a missing reading",
			args: args{
				event: selfalert.WatermarkLagHigh,
				samples: []selfalert.Sample{
					lagged(behind), lagged(behind), lagged(behind), unknownWatermark, unknownWatermark, unknownWatermark,
				},
			},
			want: followed{
				States: []string{"unknown", "unknown", "raised", "raised", "raised", "raised"},
				Lines:  1,
			},
		},
		{
			name: "a counter carried over no data does not grow",
			args: args{
				event:   selfalert.SequenceGap,
				samples: []selfalert.Sample{gaps(0), gaps(5), gaps(5), gaps(5), missing, gaps(5)},
			},
			want: followed{
				States: []string{"ok", "raised", "raised", "ok", "unknown", "ok"},
				Lines:  2,
			},
		},
		{
			name: "near full holds",
			args: args{
				event:   selfalert.CardinalityLimitReached,
				samples: []selfalert.Sample{owners(0), owners(1), owners(1), owners(0), owners(1), owners(0), owners(0)},
			},
			want: followed{
				States: []string{"ok", "raised", "raised", "raised", "raised", "raised", "ok"},
				Lines:  2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, follow(t, tt.args.event, tt.args.samples)); diff != "" {
				t.Errorf("states and lines (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLittleTrafficClearsButProvesNothing(t *testing.T) {
	late := func(offered, dropped uint64) selfalert.Sample {
		return counted(selfalert.Totals{
			Offered:     offered,
			LateDropped: dropped,
		})
	}
	got := follow(t, selfalert.LateDropRatioHigh, []selfalert.Sample{
		late(0, 0),
		late(999, 999),
		late(1_999, 1_004),
		late(2_999, 1_014),
		late(3_999, 1_025),
		late(3_999, 1_025),
		late(4_998, 2_024),
	})
	want := followed{
		States: []string{"unknown", "unknown", "ok", "ok", "raised", "raised", "unknown"},
		Lines:  2,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("states and lines (-want +got):\n%s", diff)
	}
}

func counting(count uint64) *selfalert.Sample {
	return &selfalert.Sample{
		Now: start.Add(time.Duration(count) * time.Hour),
		Graph: &selfalert.Graph{
			Counted: selfalert.Totals{
				DroppedSamples: count,
			},
		},
		TokenEpoch: &selfalert.TokenEpoch{
			Changes: count,
		},
		TokenGrants: &selfalert.TokenGrants{
			MassRevokes: count,
		},
		Feed: &selfalert.Feed{
			GapRecords: count,
		},
	}
}

func TestEveryRuleKeepsItsOwnLastSample(t *testing.T) {
	tests := []struct {
		name string
		args func(sample *selfalert.Sample)
		want string
	}{
		{
			name: "the graph",
			args: func(sample *selfalert.Sample) {
				sample.Graph = nil
			},
			want: selfalert.SketchBudgetExhausted,
		},
		{
			name: "the token epoch",
			args: func(sample *selfalert.Sample) {
				sample.TokenEpoch = nil
			},
			want: selfalert.AuthEpochChanged,
		},
		{
			name: "the token list",
			args: func(sample *selfalert.Sample) {
				sample.TokenGrants = nil
			},
			want: selfalert.AuthMassRevoke,
		},
		{
			name: "the feed",
			args: func(sample *selfalert.Sample) {
				sample.Feed = nil
			},
			want: selfalert.SequenceGap,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator := selfalert.NewEvaluator(everyRule())
			skipped := counting(1)
			tt.args(skipped)
			settled := counting(1)
			settled.Now = settled.Now.Add(time.Hour)
			raises := 0
			for _, sample := range []*selfalert.Sample{counting(1), settled, settled, skipped, settled, counting(3)} {
				for _, transition := range evaluator.Evaluate(sample) {
					if transition.Event == tt.want && transition.Raised {
						raises++
					}
				}
			}
			if raises != 2 {
				t.Errorf("%s raised %d times, want 2: one per growth and none for the skipped report", tt.want, raises)
			}
		})
	}
}
