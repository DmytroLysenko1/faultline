package matcher_test

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	restoreScenarios = 3_000
	restoreSeed      = 20261113
	matcherSection   = checkpoint.Tag(1)
)

type pairingLog struct {
	Calls    []call.Call
	Outcomes []matcher.Outcome
	Lost     []call.Lost
	Stats    matcher.Stats
}

func (l *pairingLog) lose(half call.Lost) {
	l.Lost = append(l.Lost, half)
}

func (l *pairingLog) feed(pairing *matcher.Matcher, steps []topologytest.Step) {
	for _, step := range steps {
		beginAt(pairing, step.At)
		for i := range step.Spans {
			matched, outcome := pairing.Match(&step.Spans[i])
			l.Calls = append(l.Calls, matched)
			l.Outcomes = append(l.Outcomes, outcome)
		}
	}
	l.Stats = pairing.Stats
}

func matcherCheckpoint(t *testing.T, pairing *matcher.Matcher) []byte {
	t.Helper()
	var out bytes.Buffer
	w := checkpoint.NewWriter(&out, clock.FirstAgeingVersion)
	w.Begin(matcherSection)
	pairing.WriteCheckpoint(w)
	w.End()
	if err := w.Err(); err != nil {
		t.Fatalf("write: %v", err)
	}
	return out.Bytes()
}

func restoreMatcher(limits matcher.Limits, lost func(call.Lost), data []byte) (*matcher.Matcher, error) {
	r := checkpoint.NewReader(bytes.NewReader(data))
	r.Begin(matcherSection)
	restored, err := matcher.Restore(limits, lost, r)
	if err != nil {
		return nil, err
	}
	r.End()
	return restored, r.Finish()
}

func TestARestoredMatcherPairsLikeTheOriginal(t *testing.T) {
	rng := rand.New(rand.NewPCG(restoreSeed, restoreSeed))
	for scenario := range restoreScenarios {
		limits := topologytest.RandomLimits(rng)
		steps := topologytest.RandomSteps(t, rng)
		split := rng.IntN(len(steps) + 1)
		var want, got pairingLog
		original := matcherOf(t, limits, want.lose)
		want.feed(original, steps[:split])
		data := matcherCheckpoint(t, original)
		restored, err := restoreMatcher(limits, got.lose, data)
		if err != nil {
			t.Fatalf("scenario %d: restore: %v", scenario, err)
		}
		if !bytes.Equal(data, matcherCheckpoint(t, restored)) {
			t.Fatalf("scenario %d: a restored matcher writes other bytes", scenario)
		}

		want = pairingLog{}
		want.feed(original, steps[split:])
		got.feed(restored, steps[split:])

		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("scenario %d, restored after step %d (-original +restored):\n%s", scenario, split, diff)
		}
	}
}

func TestAMatcherCheckpointNeedsRoomForItsHalves(t *testing.T) {
	limits := matcher.Limits{TTL: 10, MaxPending: 4, TombstoneTTL: 10, MaxTombstones: 4}
	original := matcherOf(t, limits, ignoreLost)
	for trace := range byte(4) {
		span := telemetrytest.Client(t, trace+1, 1, "frontend", nil)
		original.Match(&span)
	}
	smaller := limits
	smaller.MaxPending--

	_, err := restoreMatcher(smaller, ignoreLost, matcherCheckpoint(t, original))

	if !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Errorf("err = %v, want four halves refused by a queue of three", err)
	}
}

func TestAMatcherCheckpointRefusesADeadlineBeyondTheTTL(t *testing.T) {
	limits := testLimits()
	lastTombstone := func(pairing *matcher.Matcher) *time.Duration {
		closed := &pairing.Tombstones
		return &closed.Ring[(closed.Head+closed.Size-1)%len(closed.Ring)].Deadline
	}
	waiting := func(pairing *matcher.Matcher) *time.Duration {
		front, _ := pairing.Pending.Front()
		return &pairing.Pending.At(front).Deadline
	}
	tests := []struct {
		name     string
		deadline func(pairing *matcher.Matcher) *time.Duration
		later    time.Duration
		wantErr  error
	}{
		{
			name:     "a half that has just arrived",
			deadline: waiting,
		},
		{
			name:     "a half that waits longer than the ttl",
			deadline: waiting,
			later:    1,
			wantErr:  checkpoint.ErrCorrupt,
		},
		{
			name:     "a tombstone that has just been set",
			deadline: lastTombstone,
		},
		{
			name:     "a tombstone that lives longer than the ttl",
			deadline: lastTombstone,
			later:    1,
			wantErr:  checkpoint.ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pairing := newMatcher(t)
			beginAt(pairing, time.Hour)
			for _, half := range []span.Span{
				telemetrytest.Client(t, 1, 1, "frontend", nil),
				telemetrytest.Server(t, 1, 2, "cart", nil),
				telemetrytest.Client(t, 2, 1, "frontend", nil),
			} {
				pairing.Match(&half)
			}
			*tt.deadline(pairing) += tt.later

			_, err := restoreMatcher(limits, ignoreLost, matcherCheckpoint(t, pairing))

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
