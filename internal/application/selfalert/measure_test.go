package selfalert_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func lag(measures ...selfalert.Measure) selfalert.Sample {
	return selfalert.Sample{
		Feed: &selfalert.Feed{
			Lags: measures,
		},
	}
}

func fill(shares ...float64) []selfalert.Sample {
	samples := make([]selfalert.Sample, 0, len(shares))
	for _, share := range shares {
		samples = append(samples, selfalert.Sample{
			Stream: &selfalert.Stream{
				Fills: []selfalert.Measure{selfalert.Exactly(share)},
			},
		})
	}
	return samples
}

func TestAMeasuredAlertSpeaksOnlyWhenItsBoundsProveIt(t *testing.T) {
	missing := selfalert.Sample{}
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
				event:   "feed.lag_high",
				samples: []selfalert.Sample{missing, lag()},
			},
			want: followed{
				States: []string{"unknown", "unknown"},
			},
		},
		{
			name: "a lower bound below the threshold proves nothing",
			args: args{
				event:   "feed.lag_high",
				samples: []selfalert.Sample{lag(selfalert.AtLeast(0)), lag(selfalert.Within(30*time.Second, 31*time.Second))},
			},
			want: followed{
				States: []string{"unknown", "unknown"},
			},
		},
		{
			name: "at the threshold is ok",
			args: args{
				event:   "feed.lag_high",
				samples: []selfalert.Sample{lag(selfalert.Within(0, 30*time.Second))},
			},
			want: followed{
				States: []string{"ok"},
			},
		},
		{
			name: "a lower bound over the threshold raises at once",
			args: args{
				event:   "feed.lag_high",
				samples: []selfalert.Sample{lag(selfalert.AtLeast(30.001))},
			},
			want: followed{
				States: []string{"raised"},
				Lines:  1,
			},
		},
		{
			name: "no reading keeps the alert and its clear run",
			args: args{
				event: "feed.lag_high",
				samples: []selfalert.Sample{
					lag(selfalert.Exactly(40)), missing, lag(selfalert.AtLeast(1)), lag(selfalert.Exactly(0)), missing, lag(selfalert.Exactly(0)),
				},
			},
			want: followed{
				States: []string{"raised", "raised", "raised", "raised", "raised", "ok"},
				Lines:  2,
			},
		},
		{
			name: "a saw tooth around the fill limit clears after two reports not above it",
			args: args{
				event:   "journal.stream_near_full",
				samples: fill(0.85, 0.851, 0.984, 0.80, 0.90, 0.80, 0.85),
			},
			want: followed{
				States: []string{"ok", "raised", "raised", "raised", "raised", "raised", "ok"},
				Lines:  2,
			},
		},
		{
			name: "work not saved past the limit of the role",
			args: args{
				event: "checkpoint.stale",
				samples: []selfalert.Sample{
					{
						Checkpoint: &selfalert.Checkpoint{
							Unsecured: []selfalert.Measure{selfalert.Exactly(staleAfter.Seconds())},
						},
					},
					{
						Checkpoint: &selfalert.Checkpoint{
							Unsecured: []selfalert.Measure{selfalert.Exactly(staleAfter.Seconds() + 1)},
						},
					},
				},
			},
			want: followed{
				States: []string{"ok", "raised"},
				Lines:  1,
			},
		},
		{
			name: "a reading older than its limit",
			args: args{
				event: "nats.state_unread",
				samples: []selfalert.Sample{
					{
						Reads: &selfalert.Reads{
							Unread: []selfalert.Measure{selfalert.Exactly(unreadAfter.Seconds())},
						},
					},
					{
						Reads: &selfalert.Reads{
							Unread: []selfalert.Measure{selfalert.Exactly(unreadAfter.Seconds() + 1)},
						},
					},
				},
			},
			want: followed{
				States: []string{"ok", "raised"},
				Lines:  1,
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

func TestManyPartitionsGiveOneLineThatNamesTheWorst(t *testing.T) {
	healthy := func() []selfalert.Measure {
		measures := make([]selfalert.Measure, 256)
		for partition := range measures {
			measures[partition] = selfalert.Exactly(10).Of(fmt.Sprintf("p%d", partition))
		}
		return measures
	}
	raised := healthy()
	raised[7] = selfalert.Within(99*time.Second, 120*time.Second).Of("p7")
	raised[9] = selfalert.AtLeast(0).Of("p9")
	raised[200] = selfalert.Exactly(40).Of("p200")
	unread := healthy()
	unread[9] = selfalert.AtLeast(0).Of("p9")
	tests := []struct {
		name  string
		args  []selfalert.Measure
		want  []selfalert.Reading
		state string
	}{
		{
			name:  "every partition in its limit",
			args:  healthy(),
			state: "ok",
		},
		{
			name:  "one partition without a reading",
			args:  unread,
			state: "unknown",
		},
		{
			name: "two over the limit and one without a reading",
			args: raised,
			want: []selfalert.Reading{
				{
					Value:     99,
					Threshold: 30,
					Partition: "p7",
					Above:     2,
					Unknown:   1,
				},
			},
			state: "raised",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator := selfalert.NewEvaluator(selfalert.FeedRules())
			var got []selfalert.Reading
			for _, transition := range evaluator.Evaluate(new(lag(tt.args...))) {
				got = append(got, transition.Reading)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("lines (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.state, evaluator.Alerts()[0].State.String()); diff != "" {
				t.Errorf("state (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAClearedAlertNamesAPartitionAlsoWhenEveryLagIsZero(t *testing.T) {
	evaluator := selfalert.NewEvaluator(selfalert.FeedRules())
	evaluator.Evaluate(new(lag(selfalert.Exactly(40).Of("p0"), selfalert.Exactly(0).Of("p1"))))
	quiet := lag(selfalert.Exactly(0).Of("p0"), selfalert.Exactly(0).Of("p1"))
	evaluator.Evaluate(&quiet)

	cleared := evaluator.Evaluate(&quiet)

	want := []selfalert.Transition{
		{
			Event: selfalert.FeedLagHigh,
			Reading: selfalert.Reading{
				Threshold: 30,
				Partition: "p0",
			},
		},
	}
	if diff := cmp.Diff(want, cleared); diff != "" {
		t.Errorf("cleared line (-want +got):\n%s", diff)
	}
}

func TestAMeasurePrintsOnlyTheBoundsItKnows(t *testing.T) {
	tests := []struct {
		name string
		args selfalert.Measure
		want map[string]any
	}{
		{
			name: "both bounds",
			args: selfalert.Within(2*time.Second, 5*time.Second),
			want: map[string]any{
				"lag_at_least_seconds": 2.0,
				"lag_at_most_seconds":  5.0,
			},
		},
		{
			name: "an upper bound never stands below the lower one",
			args: selfalert.Within(2*time.Second, time.Second),
			want: map[string]any{
				"lag_at_least_seconds": 2.0,
				"lag_at_most_seconds":  2.0,
			},
		},
		{
			name: "no upper bound",
			args: selfalert.Within(2*time.Second, selfalert.Unbounded),
			want: map[string]any{
				"lag_at_least_seconds": 2.0,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			logtest.Logger(logs).LogAttrs(t.Context(), 0, "measured", tt.args.Attrs("lag")...)
			got := logtest.Picked(logs.Records(t), "lag_at_least_seconds", "lag_at_most_seconds")
			if diff := cmp.Diff([]map[string]any{tt.want}, got); diff != "" {
				t.Errorf("fields (-want +got):\n%s", diff)
			}
		})
	}
}

func TestATimeNeverSetIsNotRecent(t *testing.T) {
	const limit = time.Minute
	tests := []struct {
		name string
		args time.Time
		want bool
	}{
		{
			name: "never",
			args: time.Time{},
			want: false,
		},
		{
			name: "exactly the limit ago",
			args: start.Add(-limit),
			want: true,
		},
		{
			name: "past the limit",
			args: start.Add(-limit - time.Nanosecond),
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := selfalert.Recent(start, tt.args, limit); got != tt.want {
				t.Errorf("recent = %t, want %t", got, tt.want)
			}
		})
	}
}
