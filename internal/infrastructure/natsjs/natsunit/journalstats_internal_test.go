package natsunit

import (
	"context"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal/natsjournaltest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func oneSpan() []span.Span {
	return []span.Span{
		{
			TraceID: ids.TraceID{1},
			SpanID:  ids.SpanID{1},
		},
	}
}

func journalGroup(t *testing.T, journals *Journals) map[string]any {
	t.Helper()
	printed := logtest.AttrValues(journals.statsGroups(t.Context()))
	group, found := printed["journal"].(map[string]any)
	if !found || len(printed) != 1 {
		t.Fatalf("groups = %v, want the journal group alone", printed)
	}
	return group
}

func TestTheJournalGroupPrintsTheP99OfTheInterval(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(1_700_000_000, 0))
	var took time.Duration
	publisher := &natsjournaltest.Publisher{
		Answer: func(context.Context, uint16) (bool, error) {
			clock.Advance(took)
			return false, nil
		},
	}
	options := journalOptions()
	options.Clock = clock
	journals := &Journals{
		journal: natsjournaltest.Open(t, publisher, options),
	}
	intervals := []struct {
		name string
		args []time.Duration
		want map[string]any
	}{
		{
			name: "one slow answer",
			args: []time.Duration{1500 * time.Millisecond},
			want: map[string]any{
				"puback_p99_ms": int64(2000),
			},
		},
		{
			name: "one quick answer after the slow one",
			args: []time.Duration{150 * time.Millisecond},
			want: map[string]any{
				"puback_p99_ms": int64(200),
			},
		},
		{
			name: "no answers",
			want: map[string]any{},
		},
		{
			name: "an answer beyond the last bound",
			args: []time.Duration{time.Millisecond, 2500 * time.Millisecond},
			want: map[string]any{
				"puback_p99_over_ms": int64(2000),
			},
		},
	}
	for _, interval := range intervals {
		for _, wait := range interval.args {
			took = wait
			if err := journals.journal.Append(t.Context(), oneSpan()); err != nil {
				t.Fatalf("%s: Append: %v", interval.name, err)
			}
		}
		got := logtest.PickedValues(journalGroup(t, journals), "puback_p99_ms", "puback_p99_over_ms")
		difftest.Assert(t, interval.name, interval.want, got)
	}
	difftest.Assert(t, "answers of the whole life", map[string]any{
		"published": uint64(4),
	}, logtest.PickedValues(journalGroup(t, journals), "published"))
}

func TestTheJournalGroupNamesEveryCounter(t *testing.T) {
	stats := journal.Stats{
		Published:      1,
		Duplicates:     2,
		EncodeTooLarge: 3,
		Doomed:         4,
		Closing:        5,
		Interrupted:    6,
	}
	stats.Failed[natsjs.ReasonTimeout] = 7
	stats.Failed[natsjs.ReasonStreamFull] = 8
	stats.PubAck[0], stats.PubAck[len(stats.PubAck)-1] = 9, 10
	stats.Append[1] = 11
	want := map[string]any{
		"published":  uint64(1),
		"duplicates": uint64(2),
		"failed": map[string]any{
			"unexpected":             uint64(0),
			"no_responders":          uint64(0),
			"timeout":                uint64(7),
			"disconnected":           uint64(0),
			"store_failed":           uint64(0),
			"in_process":             uint64(0),
			"insufficient_resources": uint64(0),
			"stream_mismatch":        uint64(0),
			"sealed":                 uint64(0),
			"account_limits":         uint64(0),
			"stream_full":            uint64(8),
			"too_large":              uint64(0),
			"canceled":               uint64(0),
			"closed":                 uint64(0),
		},
		"encode_too_large": uint64(3),
		"doomed":           uint64(4),
		"closing":          uint64(5),
		"interrupted":      uint64(6),
		"puback_le_ms":     latencies(9, 0, 10),
		"append_le_ms":     latencies(0, 11, 0),
	}
	difftest.Assert(t, "journal group", want, logtest.AttrValues(journalAttrs(&stats)))
}

func latencies(underOne, underTwo, beyond uint64) map[string]any {
	answered := underOne + underTwo
	return map[string]any{
		"1":    underOne,
		"2":    answered,
		"5":    answered,
		"10":   answered,
		"25":   answered,
		"50":   answered,
		"100":  answered,
		"200":  answered,
		"250":  answered,
		"500":  answered,
		"1000": answered,
		"2000": answered,
		"+Inf": answered + beyond,
	}
}
