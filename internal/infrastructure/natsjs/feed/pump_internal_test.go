package feed

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

const (
	receiveLimit = 64
	longWait     = time.Hour
	shortWait    = time.Second
	waitBudget   = 500 * time.Millisecond
	resetStop    = 20 * time.Second
	resetLinger  = time.Second
)

func receiveNow(t *testing.T, feed *Feed) ([]processing.Delivery, error) {
	t.Helper()
	synctest.Wait()
	return feed.Receive(t.Context(), receiveLimit, 0)
}

func TestAPartitionIsHandedOutInOrderWithPositionsAndHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		first, second := spansOf(t, 0), spansOf(t, 10)
		h.reader.push(
			step{next: batchAt(t, 1, first, at(0), at(time.Second))},
			step{next: batchAt(t, 2, second, at(2*time.Second), at(2*time.Second))},
			step{next: heartbeatAt(t, 3, at(3*time.Second), at(4*time.Second))},
		)

		got, err := receiveNow(t, h.feed)

		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		want := []received{
			{Sequence: 1, ReceivedAt: at(0), Spans: spansPerRecord},
			{Sequence: 2, ReceivedAt: at(2 * time.Second), Spans: spansPerRecord},
			{Sequence: 3, Heartbeat: true, ReceivedAt: at(3 * time.Second)},
		}
		if diff := cmp.Diff(want, summarize(got)); diff != "" {
			t.Errorf("deliveries mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(first, got[0].Batch().Spans); diff != "" {
			t.Errorf("first batch spans mismatch (-want +got):\n%s", diff)
		}
		if got[0].Position().Partition != 0 || got[2].Bytes() != 0 {
			t.Errorf("first position %+v, heartbeat credit %d; want partition 0 and no credit",
				got[0].Position(), got[2].Bytes())
		}
	})
}

func TestStatsKeepEveryReadRecordAccountedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.reader.push(
			step{next: batchAt(t, 1, spansOf(t, 0), at(0), at(0))},
			step{next: heartbeatAt(t, 2, at(time.Second), at(time.Second))},
		)
		got, err := receiveNow(t, h.feed)
		if err != nil || len(got) != 2 {
			t.Fatalf("Receive = %d deliveries, %v; want 2", len(got), err)
		}

		got[0].Release()
		got[0].Release()
		got[1].Release()

		stats := h.feed.Stats()
		if stats.Read != stats.DeliveredBatches+stats.Heartbeats+stats.Held {
			t.Errorf("read %d != delivered %d + heartbeats %d + held %d", stats.Read, stats.DeliveredBatches,
				stats.Heartbeats, stats.Held)
		}
		want := Stats{
			Read:             2,
			DeliveredBatches: 1,
			Heartbeats:       1,
			Released:         2,
		}
		if diff := cmp.Diff(want, stats); diff != "" {
			t.Errorf("stats mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestARecordThatWaitsForTheDLQIsReadAndNotFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.letters.refusals = []error{context.DeadlineExceeded}
		h.reader.push(step{
			next: withCorruptBody(batchAt(t, 1, spansOf(t, 0), at(0), at(5*time.Second))),
		})
		synctest.Wait()

		waiting := h.feed.Progress()
		got, err := h.feed.Receive(t.Context(), receiveLimit, 2*deadLetterRetryGap)
		if err != nil || len(got) != 0 {
			t.Fatalf("Receive = %d deliveries, %v, want none", len(got), err)
		}
		stored := h.feed.Progress()

		want := []tail.Progress{
			{
				ReadThrough:  1,
				ReadStamp:    at(5 * time.Second),
				WaitingSince: at(5 * time.Second),
			},
			{
				ReadThrough:     1,
				ReadStamp:       at(5 * time.Second),
				FinishedThrough: 1,
			},
		}
		if diff := cmp.Diff(want, []tail.Progress{waiting, stored}); diff != "" {
			t.Errorf("progress before and after the DLQ took the record (-want +got):\n%s", diff)
		}
	})
}

func TestReceivedAtTakesTheEarlierClockAndNeverGoesBack(t *testing.T) {
	type stamps struct {
		leader    time.Time
		writer    time.Time
		heartbeat bool
	}
	tests := []struct {
		name        string
		resumedAt   time.Time
		records     []stamps
		want        []time.Time
		wantClamped uint64
		wantSkew    time.Duration
	}{
		{
			name:     "a writer behind the leader gives the writer's time",
			records:  []stamps{{leader: at(5 * time.Second), writer: at(2 * time.Second)}},
			want:     []time.Time{at(2 * time.Second)},
			wantSkew: 3 * time.Second,
		},
		{
			name:     "a leader whose clock runs ahead does not pass the min",
			records:  []stamps{{leader: at(time.Hour), writer: at(time.Second)}},
			want:     []time.Time{at(time.Second)},
			wantSkew: time.Hour - time.Second,
		},
		{
			name: "a step back keeps the previous time",
			records: []stamps{
				{leader: at(10 * time.Second), writer: at(10 * time.Second)},
				{leader: at(4 * time.Second), writer: at(4 * time.Second)},
				{leader: at(12 * time.Second), writer: at(12 * time.Second)},
			},
			want:        []time.Time{at(10 * time.Second), at(10 * time.Second), at(12 * time.Second)},
			wantClamped: 1,
		},
		{
			name:    "a heartbeat carries journal time, so its skew is not counted",
			records: []stamps{{leader: at(5 * time.Second), writer: at(2 * time.Second), heartbeat: true}},
			want:    []time.Time{at(2 * time.Second)},
		},
		{
			name:        "after a restore the checkpoint's time is the floor",
			resumedAt:   at(time.Minute),
			records:     []stamps{{leader: at(30 * time.Second), writer: at(30 * time.Second)}},
			want:        []time.Time{at(time.Minute)},
			wantClamped: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := open(t, &Start{ReceivedAt: tt.resumedAt}, testOptions(), answering())
				for index, stamp := range tt.records {
					next := batchAt(t, uint64(index+1), spansOf(t, 0), stamp.writer, stamp.leader)
					if stamp.heartbeat {
						next = heartbeatAt(t, uint64(index+1), stamp.writer, stamp.leader)
					}
					h.reader.push(step{next: next})
				}

				got, err := receiveNow(t, h.feed)

				if err != nil {
					t.Fatalf("Receive: %v", err)
				}
				stamped := make([]time.Time, 0, len(got))
				for _, delivery := range got {
					stamped = append(stamped, delivery.Batch().ReceivedAt)
				}
				if diff := cmp.Diff(tt.want, stamped); diff != "" {
					t.Errorf("ReceivedAt mismatch (-want +got):\n%s", diff)
				}
				stats := h.feed.Stats()
				if stats.ReceivedAtClamped != tt.wantClamped || stats.ClockSkewMax != tt.wantSkew {
					t.Errorf("clamped %d and skew %s, want %d and %s", stats.ReceivedAtClamped, stats.ClockSkewMax,
						tt.wantClamped, tt.wantSkew)
				}
			})
		})
	}
}

func TestARejectedRecordLeavesTheReceiveTimeOfTheNextAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		rejected := withCorruptBody(batchAt(t, 2, spansOf(t, 0), at(time.Hour), at(time.Hour)))
		for _, next := range []*message{
			batchAt(t, 1, spansOf(t, 0), at(0), at(0)),
			rejected,
			batchAt(t, 3, spansOf(t, 10), at(time.Second), at(time.Second)),
		} {
			h.reader.push(step{
				next: next,
			})
		}

		got, err := receiveNow(t, h.feed)

		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		want := []received{
			{
				Sequence:   1,
				ReceivedAt: at(0),
				Spans:      spansPerRecord,
			},
			{
				Sequence:   3,
				ReceivedAt: at(time.Second),
				Spans:      spansPerRecord,
			},
		}
		if diff := cmp.Diff(want, summarize(got)); diff != "" {
			t.Errorf("deliveries mismatch (-want +got):\n%s", diff)
		}
		letter := storedLetter{
			Sequence: 2,
			Reason:   "body",
			High:     2,
			Bytes:    len(rejected.data),
		}
		if diff := cmp.Diff([]storedLetter{letter}, h.letters.copies()); diff != "" {
			t.Errorf("DLQ mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestARecordKeepsTheTimeNATSPutOnItAndTheTimeOfItsWriter(t *testing.T) {
	type origin struct {
		StampedAt time.Time
		WrittenAt time.Time
	}
	want := []origin{
		{
			StampedAt: at(10 * time.Second),
			WrittenAt: at(2 * time.Second),
		},
		{
			StampedAt: at(4 * time.Second),
			WrittenAt: at(time.Hour),
		},
		{
			StampedAt: at(12 * time.Second),
			WrittenAt: at(time.Second),
		},
	}
	synctest.Test(t, func(t *testing.T) {
		h := open(t, &Start{}, testOptions(), answering())
		h.reader.push(step{
			next: batchAt(t, 1, spansOf(t, 0), want[0].WrittenAt, want[0].StampedAt),
		})
		h.reader.push(step{
			next: batchAt(t, 2, spansOf(t, 1), want[1].WrittenAt, want[1].StampedAt),
		})
		h.reader.push(step{
			next: heartbeatAt(t, 3, want[2].WrittenAt, want[2].StampedAt),
		})

		received, err := receiveNow(t, h.feed)

		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		got := lo.Map(received, func(delivery processing.Delivery, _ int) origin {
			made := delivery.Batch()
			return origin{
				StampedAt: made.StampedAt,
				WrittenAt: made.WrittenAt,
			}
		})
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("origin of the records (-want +got):\n%s", diff)
		}
	})
}

func TestTheReceiverMayChangeTheBatchItWasGiven(t *testing.T) {
	const records = 64
	synctest.Test(t, func(t *testing.T) {
		h := open(t, &Start{}, testOptions(), answering())
		for sequence := range uint64(records) {
			h.reader.push(step{
				next: heartbeatAt(t, sequence+1, at(0), at(0)),
			})
		}

		for range records {
			received, err := h.feed.Receive(t.Context(), 1, time.Second)
			if err != nil || len(received) != 1 {
				t.Fatalf("Receive = %d deliveries, %v, want one", len(received), err)
			}
			received[0].Batch().Heartbeat = false
			received[0].Release()
		}

		synctest.Wait()
		if got := h.feed.Stats().Heartbeats; got != records {
			t.Errorf("%d heartbeats counted, want %d", got, records)
		}
	})
}

func TestPositionsOnlyGrowAndARemovedRangeIsCountedAsAGap(t *testing.T) {
	tests := []struct {
		name      string
		after     uint64
		first     uint64
		sequences []uint64
		wantGaps  uint64
		wantErr   error
	}{
		{
			name:      "a first start takes the first record it finds",
			first:     7,
			sequences: []uint64{7, 8},
		},
		{
			name:      "a first start whose first records go before they are read",
			first:     7,
			sequences: []uint64{9, 10},
			wantGaps:  2,
		},
		{
			name:      "a first start leaves out what a late replica still holds before its start",
			first:     7,
			sequences: []uint64{5, 6, 7, 8},
		},
		{
			name:      "a first start counts only the gap behind its start",
			first:     7,
			sequences: []uint64{5, 9},
			wantGaps:  2,
		},
		{
			name:      "a first start is strict from its first record on",
			first:     7,
			sequences: []uint64{5, 7, 6},
			wantErr:   ErrConsumerLost,
		},
		{
			name:      "a resumed start takes nothing at its position",
			after:     10,
			sequences: []uint64{10, 11},
			wantErr:   ErrConsumerLost,
		},
		{name: "a hole in the middle", sequences: []uint64{1, 2, 5}, wantGaps: 2},
		{name: "a hole right after the checkpoint", after: 10, sequences: []uint64{13}, wantGaps: 2},
		{name: "a record read twice stops the feed", sequences: []uint64{1, 2, 2}, wantErr: ErrConsumerLost},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := answering()
				stream.atOpen = identity{
					Created: streamCreated(),
					First:   tt.first,
					Last:    lastStreamRecord,
				}
				h := open(t, &Start{
					After: processing.Position{
						Sequence: tt.after,
					},
				}, testOptions(), stream)
				for _, sequence := range tt.sequences {
					h.reader.push(step{next: heartbeatAt(t, sequence, at(0), at(0))})
				}

				_, err := receiveNow(t, h.feed)
				if err == nil {
					_, err = receiveNow(t, h.feed)
				}

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Receive = %v, want %v", err, tt.wantErr)
				}
				if gaps := h.feed.Stats().SequenceGapRecords; gaps != tt.wantGaps {
					t.Errorf("gap of %d records, want %d", gaps, tt.wantGaps)
				}
			})
		})
	}
}

func TestARecordBeforeTheFirstStartIsNeitherReadNorHandedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := open(t, &Start{}, testOptions(), &fakeStream{
			atOpen: identity{
				Created: streamCreated(),
				First:   7,
				Last:    lastStreamRecord,
			},
		})
		h.reader.push(
			step{
				next: garbageAt(5),
			},
			step{
				next: batchAt(t, 6, spansOf(t, 0), at(0), at(0)),
			},
		)
		synctest.Wait()
		before := h.feed.Progress()
		h.reader.push(step{
			next: batchAt(t, 7, spansOf(t, 0), at(time.Second), at(time.Second)),
		})

		got, err := receiveNow(t, h.feed)
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}

		if diff := cmp.Diff(tail.Progress{
			ReadThrough:     6,
			FinishedThrough: 6,
		}, before); diff != "" {
			t.Errorf("progress before the first record (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff([]received{
			{
				Sequence:   7,
				ReceivedAt: at(time.Second),
				Spans:      spansPerRecord,
			},
		}, summarize(got)); diff != "" {
			t.Errorf("handed out (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(Stats{
			Read:               1,
			DeliveredBatches:   1,
			BeforeStartRecords: 2,
			PurgedThrough:      6,
		}, h.feed.Stats()); diff != "" {
			t.Errorf("stats (-want +got):\n%s", diff)
		}
	})
}

func TestTheCreditHoldsThePumpUntilADeliveryIsReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := batchAt(t, 1, spansOf(t, 0), at(0), at(0))
		options := testOptions()
		options.MaxBytes, options.MaxFootprint = weightOf(t, first), weightOf(t, first)
		h := open(t, &Start{}, options, answering())
		h.reader.push(step{next: first}, step{next: batchAt(t, 2, spansOf(t, 10), at(0), at(0))})

		got, err := receiveNow(t, h.feed)
		if err != nil || len(got) != 1 {
			t.Fatalf("first Receive = %d deliveries, %v; want 1", len(got), err)
		}
		held, err := receiveNow(t, h.feed)
		if err != nil || len(held) != 0 {
			t.Fatalf("Receive with the credit spent = %d deliveries, %v; want none", len(held), err)
		}
		if stats := h.feed.Stats(); stats.Read != 2 || stats.Held != 1 {
			t.Fatalf("read %d, held %d; want the second record read and held", stats.Read, stats.Held)
		}

		got[0].Release()
		next, err := receiveNow(t, h.feed)

		if err != nil || len(next) != 1 || next[0].Position().Sequence != 2 {
			t.Errorf("Receive after Release = %v, %v; want position 2", summarize(next), err)
		}
	})
}

func TestNothingFromARecreatedConsumerIsHandedOutBeforeTheStreamIsChecked(t *testing.T) {
	timeout := answer{err: context.DeadlineExceeded}
	tests := []struct {
		name          string
		steps         func(t *testing.T) []step
		stream        *fakeStream
		wantErr       error
		wantDelivered uint64
		wantFailures  uint64
		wantTook      time.Duration
	}{
		{
			name: "a record of a recreated stream",
			steps: func(t *testing.T) []step {
				return []step{{rename: secondConsumer, next: batchAt(t, 1, spansOf(t, 0), at(0), at(0))}}
			},
			stream:  answering(answer{found: identity{Created: recreated()}}),
			wantErr: ErrStreamIdentity,
		},
		{
			name:    "silence from a stream recreated empty",
			steps:   func(*testing.T) []step { return []step{{rename: secondConsumer}} },
			stream:  answering(answer{found: identity{Created: recreated()}}),
			wantErr: ErrStreamIdentity,
		},
		{
			name:    "a deleted stream",
			steps:   func(*testing.T) []step { return []step{{rename: secondConsumer}} },
			stream:  answering(answer{err: jetstream.ErrStreamNotFound}),
			wantErr: ErrStreamIdentity,
		},
		{
			name:    "a stream that refuses to answer",
			steps:   func(*testing.T) []step { return []step{{rename: secondConsumer}} },
			stream:  answering(answer{err: jetstream.ErrJetStreamNotEnabled}),
			wantErr: ErrConsumerLost,
		},
		{
			name: "a stream that does not answer for the whole budget",
			steps: func(t *testing.T) []step {
				return []step{{rename: secondConsumer, next: batchAt(t, 1, spansOf(t, 0), at(0), at(0))}}
			},
			stream:       answering(answer{takes: longWait}),
			wantErr:      ErrConsumerLost,
			wantFailures: 12,
			wantTook:     identityBudget,
		},
		{
			name: "a stream that answers on the third try",
			steps: func(t *testing.T) []step {
				return []step{{rename: secondConsumer, next: batchAt(t, 1, spansOf(t, 0), at(0), at(0))}}
			},
			stream: answering(timeout, answer{err: nats.ErrNoResponders},
				answer{found: identity{Created: streamCreated()}}),
			wantDelivered: 1,
			wantFailures:  2,
			wantTook:      2 * identityRetryGap,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := open(t, &Start{}, testOptions(), tt.stream)
				started := time.Now()
				h.reader.push(tt.steps(t)...)

				got, err := h.feed.Receive(t.Context(), receiveLimit, longWait)

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Receive = %v, want %v", err, tt.wantErr)
				}
				if took := time.Since(started); took != tt.wantTook {
					t.Errorf("answered after %s, want %s", took, tt.wantTook)
				}
				synctest.Wait()
				stats := h.feed.Stats()
				if uint64(len(got)) != tt.wantDelivered || stats.DeliveredBatches != tt.wantDelivered {
					t.Errorf("%d handed out, %d delivered; want %d", len(got), stats.DeliveredBatches, tt.wantDelivered)
				}
				if stats.ConsumerResets != 1 || stats.IdentityCheckFailures != tt.wantFailures {
					t.Errorf("resets %d, identity failures %d; want 1 and %d", stats.ConsumerResets,
						stats.IdentityCheckFailures, tt.wantFailures)
				}
			})
		})
	}
}

func TestAConsumerCheckedOnceIsNotCheckedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := answering()
		h := open(t, &Start{}, testOptions(), stream)
		h.reader.push(
			step{rename: secondConsumer, next: heartbeatAt(t, 1, at(0), at(0))},
			step{next: heartbeatAt(t, 2, at(0), at(0))},
			step{},
		)

		got, err := receiveNow(t, h.feed)

		if err != nil || len(got) != 2 {
			t.Fatalf("Receive = %d deliveries, %v; want 2", len(got), err)
		}
		if calls := stream.described(); calls != 1 {
			t.Errorf("the stream was read %d times, want once for the one new consumer", calls)
		}
	})
}

func TestTheFeedStopsWithItsCauseAndHandsOutNothingMore(t *testing.T) {
	tests := []struct {
		name     string
		failing  func(t *testing.T, h *harness) step
		wantErr  error
		wantStop StopReason
	}{
		{
			name:     "a stream deleted while nats.go recreated the consumer",
			failing:  func(*testing.T, *harness) step { return step{err: jetstream.ErrStreamNotFound} },
			wantErr:  ErrStreamIdentity,
			wantStop: StopIdentity,
		},
		{
			name:     "a consumer nats.go could not recreate",
			failing:  func(*testing.T, *harness) step { return step{err: errors.New("reset attempts exhausted")} },
			wantErr:  ErrConsumerLost,
			wantStop: StopConsumerLost,
		},
		{
			name:     "a record of a version this processor does not know",
			failing:  func(t *testing.T, _ *harness) step { return step{next: unknownVersionAt(t, 2)} },
			wantErr:  ErrUnknownRecordVersion,
			wantStop: StopUnknownVersion,
		},
		{
			name: "a corrupt record the DLQ refuses for good",
			failing: func(_ *testing.T, h *harness) step {
				h.letters.refuse(&jetstream.APIError{ErrorCode: codeSealed})
				return step{next: &message{data: []byte("garbage"), sequence: 2}}
			},
			wantErr:  ErrDeadLetterRejected,
			wantStop: StopDeadLetterRejected,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := openPlain(t)
				h.reader.push(step{next: heartbeatAt(t, 1, at(0), at(0))}, tt.failing(t, h))
				synctest.Wait()

				got, err := h.feed.Receive(t.Context(), receiveLimit, longWait)

				if !errors.Is(err, tt.wantErr) || len(got) != 0 {
					t.Fatalf("Receive = %d deliveries, %v; want none and %v, the queued heartbeat withheld", len(got),
						err, tt.wantErr)
				}
				if again, err := h.feed.Receive(t.Context(), receiveLimit, 0); !errors.Is(err, tt.wantErr) {
					t.Errorf("Receive again = %d deliveries, %v; want %v", len(again), err, tt.wantErr)
				}
				if stop := h.feed.Stats().Stop; stop != tt.wantStop {
					t.Errorf("stop reason %s, want %s", stop, tt.wantStop)
				}
			})
		})
	}
}

func TestALostLeaseAnswersAtOnceEvenWithDeliveriesQueued(t *testing.T) {
	tests := []struct {
		name    string
		maxWait time.Duration
		queued  bool
		closed  bool
	}{
		{name: "lost before the receive", queued: true},
		{name: "lost while the receive waits", maxWait: longWait},
		{name: "lost after Close, while the queue drains", queued: true, closed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := openPlain(t)
				if tt.queued {
					h.reader.push(step{next: heartbeatAt(t, 1, at(0), at(0))})
					synctest.Wait()
					if tt.closed {
						h.feed.Close()
					}
					h.lease.lose()
				}
				if !tt.queued {
					time.AfterFunc(time.Second, h.lease.lose)
				}

				got, err := h.feed.Receive(t.Context(), receiveLimit, tt.maxWait)

				if !errors.Is(err, ownership.ErrLeaseLost) || len(got) != 0 {
					t.Fatalf("Receive = %d deliveries, %v; want none and ownership.ErrLeaseLost", len(got), err)
				}
				if stop := h.feed.Stats().Stop; stop != StopLeaseLost && !tt.closed {
					t.Errorf("stop reason %s, want lease_lost", stop)
				}
			})
		})
	}
}

func TestCloseHandsOutWhatIsQueuedThenErrFeedClosedForGood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.reader.push(step{next: heartbeatAt(t, 1, at(0), at(0))}, step{next: heartbeatAt(t, 2, at(0), at(0))})
		synctest.Wait()

		h.feed.Close()
		got, err := h.feed.Receive(t.Context(), receiveLimit, longWait)
		_, closed := h.feed.Receive(t.Context(), receiveLimit, longWait)

		if err != nil || len(got) != 2 {
			t.Fatalf("Receive after Close = %d deliveries, %v; want the 2 queued", len(got), err)
		}
		if !errors.Is(closed, processing.ErrFeedClosed) {
			t.Errorf("Receive once drained = %v, want ErrFeedClosed", closed)
		}
		if err := h.feed.Wait(t.Context()); err != nil {
			t.Errorf("Wait: %v", err)
		}
		if stop := h.feed.Stats().Stop; stop != StopClosed {
			t.Errorf("stop reason %s, want closed", stop)
		}
	})
}

func TestCloseDuringAConsumerResetAnswersAtOnceAndWaitKeepsItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.reader.stopTakes, h.reader.lingers = resetStop, resetLinger
		h.reader.push(step{hang: true})
		synctest.Wait()
		started := time.Now()

		h.feed.Close()
		_, err := h.feed.Receive(t.Context(), receiveLimit, longWait)
		answered := time.Since(started)
		budget, cancel := context.WithTimeout(t.Context(), waitBudget)
		defer cancel()
		abandoned := h.feed.Wait(budget)

		if !errors.Is(err, processing.ErrFeedClosed) || answered != 0 {
			t.Errorf("Receive after Close = %v after %s, want ErrFeedClosed at once", err, answered)
		}
		if !errors.Is(abandoned, context.DeadlineExceeded) {
			t.Errorf("Wait within %s = %v, want DeadlineExceeded while nats.go stops the reset", waitBudget, abandoned)
		}
		if err := h.feed.Wait(t.Context()); err != nil || time.Since(started) != resetStop+resetLinger {
			t.Errorf("Wait = %v after %s, want nil once the consumer and the pump stopped at %s", err,
				time.Since(started), resetStop+resetLinger)
		}
	})
}

func TestReceiveWaitsForTheFirstDeliveryAndTakesTheReadyOnesUpToLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		later := []step{
			{next: heartbeatAt(t, 1, at(0), at(0))},
			{next: heartbeatAt(t, 2, at(0), at(0))},
			{next: heartbeatAt(t, 3, at(0), at(0))},
		}
		time.AfterFunc(shortWait, func() { h.reader.push(later...) })
		started := time.Now()

		first, err := h.feed.Receive(t.Context(), 2, longWait)

		if err != nil || len(first) == 0 || time.Since(started) != shortWait {
			t.Fatalf("Receive = %d deliveries, %v after %s; want the first after %s", len(first), err,
				time.Since(started), shortWait)
		}
		synctest.Wait()
		rest, err := h.feed.Receive(t.Context(), 2, 0)
		if err != nil || len(first)+len(rest) != 3 || len(rest) > 2 {
			t.Errorf("then %d deliveries, %v; want the remaining of 3, at most 2", len(rest), err)
		}
	})
}

func TestReceiveRefusesABadLimitAndACanceledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := h.feed.Receive(t.Context(), 0, 0); !errors.Is(err, ErrInvalidLimit) {
			t.Errorf("limit 0 = %v, want ErrInvalidLimit", err)
		}
		if _, err := h.feed.Receive(canceled, receiveLimit, 0); !errors.Is(err, context.Canceled) {
			t.Errorf("canceled = %v, want context.Canceled", err)
		}
		waiting, stop := context.WithCancel(t.Context())
		time.AfterFunc(shortWait, stop)
		if _, err := h.feed.Receive(waiting, receiveLimit, longWait); !errors.Is(err, context.Canceled) {
			t.Errorf("canceled while waiting = %v, want context.Canceled", err)
		}
	})
}

func TestCloseStopsAPumpThatWaitsForCreditOrForReceive(t *testing.T) {
	tests := []struct {
		name       string
		oneBatch   bool
		heartbeats int
	}{
		{name: "waiting for credit", oneBatch: true},
		{name: "waiting for a full queue to drain", heartbeats: queuedDeliveries + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, second := batchAt(t, 1, spansOf(t, 0), at(0), at(0)), batchAt(t, 2, spansOf(t, 10), at(0), at(0))
				options := testOptions()
				if tt.oneBatch {
					options.MaxBytes, options.MaxFootprint = weightOf(t, first), weightOf(t, first)
				}
				h := open(t, &Start{}, options, answering())
				h.reader.push(step{next: first}, step{next: second})
				for index := range tt.heartbeats {
					h.reader.push(step{next: heartbeatAt(t, uint64(index+3), at(0), at(0))})
				}
				synctest.Wait()

				h.feed.Close()

				if err := h.feed.Wait(t.Context()); err != nil {
					t.Errorf("Wait after Close = %v, want the pump stopped", err)
				}
				if read := h.feed.Stats().Read; read == 0 {
					t.Error("the pump read nothing before Close")
				}
			})
		})
	}
}

func TestAWaitingReceiveIsAnsweredByAHaltAtOnce(t *testing.T) {
	tests := []struct {
		name    string
		halt    func(t *testing.T, h *harness) func()
		wantErr error
	}{
		{
			name:    "Close",
			halt:    func(_ *testing.T, h *harness) func() { return h.feed.Close },
			wantErr: processing.ErrFeedClosed,
		},
		{
			name: "a record of an unknown version",
			halt: func(t *testing.T, h *harness) func() {
				return func() { h.reader.push(step{next: unknownVersionAt(t, 1)}) }
			},
			wantErr: ErrUnknownRecordVersion,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := openPlain(t)
				time.AfterFunc(shortWait, tt.halt(t, h))
				started := time.Now()

				got, err := h.feed.Receive(t.Context(), receiveLimit, longWait)

				if !errors.Is(err, tt.wantErr) || len(got) != 0 || time.Since(started) != shortWait {
					t.Errorf("Receive = %d deliveries, %v after %s; want %v at %s", len(got), err,
						time.Since(started), tt.wantErr, shortWait)
				}
			})
		})
	}
}

func TestEveryStopReasonHasItsMetricName(t *testing.T) {
	got := make([]string, 0, stopReasonCount+1)
	for reason := range stopReasonCount + 1 {
		got = append(got, reason.String())
	}

	want := []string{"none", "closed", "lease_lost", "identity", "unknown_version", "systemic_corruption",
		"dead_letter_rejected", "consumer_lost", "unknown"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("stop reason names mismatch (-want +got):\n%s", diff)
	}
}

func TestADeliveryQueuedAfterTheClosedAnswerIsNotHandedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.feed.Close()
		if _, err := h.feed.Receive(t.Context(), receiveLimit, 0); !errors.Is(err, processing.ErrFeedClosed) {
			t.Fatalf("Receive after Close = %v, want ErrFeedClosed", err)
		}

		h.feed.deliveries <- &delivery{position: processing.Position{Sequence: 1}}
		got, err := h.feed.Receive(t.Context(), receiveLimit, longWait)

		if !errors.Is(err, processing.ErrFeedClosed) || len(got) != 0 {
			t.Errorf("Receive once closed = %d deliveries, %v; want ErrFeedClosed for good", len(got), err)
		}
	})
}

func TestALeaseLostWhileReceiveReadsWinsOverWhatItRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := openPlain(t)
		h.reader.push(step{next: batchAt(t, 1, spansOf(t, 0), at(0), at(0))})
		synctest.Wait()
		h.lease.lock.Lock()
		h.lease.lostAt = h.lease.looks + 2
		h.lease.lock.Unlock()

		got, err := h.feed.Receive(t.Context(), receiveLimit, 0)

		if !errors.Is(err, ownership.ErrLeaseLost) || len(got) != 0 {
			t.Fatalf("Receive = %d deliveries, %v; want none and ownership.ErrLeaseLost", len(got), err)
		}
		stats := h.feed.Stats()
		if stats.Released != 0 || stats.Unreleased() != 1 {
			t.Errorf("%d deliveries released and %d not, want the dropped one unreleased", stats.Released, stats.Unreleased())
		}
		if finished := h.feed.Progress().FinishedThrough; finished != 0 {
			t.Errorf("finished through %d, want 0: nobody applied the dropped record", finished)
		}
	})
}
