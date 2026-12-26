package journal_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal/natsjournaltest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	requestSpans    = 40
	concurrentCalls = 32
	answerDelay     = time.Second
	callerBudget    = 10 * time.Second
	lastOfFour      = uint16(3)
)

func TestPrepareRefusesOptionsItCannotKeep(t *testing.T) {
	tests := []struct {
		name string
		args func(*journal.Options)
	}{
		{
			name: "no clock",
			args: func(o *journal.Options) {
				o.Clock = nil
			},
		},
		{
			name: "no tenant",
			args: func(o *journal.Options) {
				o.Tenant = ""
			},
		},
		{
			name: "a tenant that is not a DNS label",
			args: func(o *journal.Options) {
				o.Tenant = "Tenant_A"
			},
		},
		{
			name: "no partitions",
			args: func(o *journal.Options) {
				o.Topology.Partitions = 0
			},
		},
		{
			name: "more partitions than streams",
			args: func(o *journal.Options) {
				o.Topology.Partitions = natsjs.MaxPartitions + 1
			},
		},
		{
			name: "a publish timeout below its floor",
			args: func(o *journal.Options) {
				o.PublishTimeout = journal.MinPublishTimeout - time.Nanosecond
			},
		},
		{
			name: "a publish timeout above its ceiling",
			args: func(o *journal.Options) {
				o.PublishTimeout = journal.MaxPublishTimeout + time.Nanosecond
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsOf(topologyOf(fourPartitions, oneReplica))
			tt.args(options)

			prepared, err := journal.Prepare(options)

			if !errors.Is(err, journal.ErrInvalidOptions) {
				t.Errorf("Prepare = %v, want ErrInvalidOptions", err)
			}
			if prepared != nil {
				t.Errorf("Prepare = %+v, want nothing prepared from refused options", prepared)
			}
		})
	}
	if _, err := journal.Prepare(nil); !errors.Is(err, journal.ErrInvalidOptions) {
		t.Errorf("Prepare(nil options) = %v, want ErrInvalidOptions", err)
	}
}

func TestPrepareKeepsTheOptionsItAccepted(t *testing.T) {
	options := optionsOf(topologyOf(fourPartitions, oneReplica))

	prepared, err := journal.Prepare(options)

	if err != nil {
		t.Fatalf("Prepare = %v, want valid options accepted", err)
	}
	if diff := cmp.Diff(*options, prepared.Options); diff != "" {
		t.Errorf("prepared options (-want +got):\n%s", diff)
	}
}

func TestAPreparedJournalRefusesToOpenWithoutAPublisher(t *testing.T) {
	prepared, err := journal.Prepare(optionsOf(topologyOf(fourPartitions, oneReplica)))
	if err != nil {
		t.Fatalf("Prepare = %v, want valid options accepted", err)
	}

	opened, err := prepared.Open(nil)

	if !errors.Is(err, journal.ErrInvalidOptions) {
		t.Errorf("Open(nil publisher) = %v, want ErrInvalidOptions", err)
	}
	if opened != nil {
		t.Errorf("Open(nil publisher) = %+v, want no journal", opened)
	}
}

func TestValidateReportsEveryRefusedOptionOnceUnderItsField(t *testing.T) {
	tests := []struct {
		name    string
		args    func(*journal.Options)
		want    []string
		wantErr []error
	}{
		{
			name: "a topology refusal keeps its own kind and adds the journal's",
			args: func(o *journal.Options) {
				o.Topology.Partitions = 0
			},
			want:    []string{"natsjs.Partitions: 0 partitions, want 1..256"},
			wantErr: []error{journal.ErrInvalidOptions, natsjs.ErrInvalidTopology, fielderr.ErrConfig},
		},
		{
			name: "a tenant, a topology and a timeout refused together",
			args: func(o *journal.Options) {
				o.Tenant = ""
				o.Topology.Replicas = 2
				o.PublishTimeout = 0
			},
			want: []string{
				"journal.Tenant: " + record.ValidateTenant("").Error(),
				"natsjs.Replicas: 2 replicas, want 1, 3 or 5",
				"journal.PublishTimeout: 0s must not be below 200ms",
			},
			wantErr: []error{journal.ErrInvalidOptions, natsjs.ErrInvalidTopology, fielderr.ErrBelow, fielderr.ErrConfig},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsOf(topologyOf(fourPartitions, oneReplica))
			tt.args(options)

			err := options.Validate()

			for _, wantErr := range tt.wantErr {
				if !errors.Is(err, wantErr) {
					t.Errorf("Validate = %v, want %v", err, wantErr)
				}
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAPublishTimeoutIsRefusedOutsideItsBounds(t *testing.T) {
	tests := []struct {
		name    string
		args    time.Duration
		want    []string
		wantErr error
	}{
		{
			name:    "a negative publish timeout",
			args:    -10 * time.Second,
			want:    []string{"journal.PublishTimeout: -10s must not be below 200ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name:    "no publish timeout",
			args:    0,
			want:    []string{"journal.PublishTimeout: 0s must not be below 200ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name:    "a publish timeout that leaves no attempt after the reserve",
			args:    doomedAt,
			want:    []string{"journal.PublishTimeout: 150ms must not be below 200ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name:    "just below the floor",
			args:    200*time.Millisecond - time.Nanosecond,
			want:    []string{"journal.PublishTimeout: 199.999999ms must not be below 200ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "the floor",
			args: 200 * time.Millisecond,
		},
		{
			name: "the ceiling",
			args: 3 * time.Second,
		},
		{
			name:    "just above the ceiling",
			args:    3*time.Second + time.Nanosecond,
			want:    []string{"journal.PublishTimeout: 3.000000001s must not be above 3s"},
			wantErr: fielderr.ErrAbove,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsOf(topologyOf(fourPartitions, oneReplica))
			options.PublishTimeout = tt.args

			err := options.Validate()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryPartitionGetsOneRecordOfItsOwnSpansInRequestOrder(t *testing.T) {
	publisher := acking()
	spans := spansAcross(requestSpans, 1)

	if err := appendWithin(t, newJournal(t, publisher, fourPartitions), callerBudget, spans); err != nil {
		t.Fatalf("Append: %v", err)
	}

	calls := publisher.Calls()
	if diff := cmp.Diff([]uint16{0, 1, 2, 3}, partitionsOf(publisher.Calls())); diff != "" {
		t.Fatalf("published partitions (-want +got):\n%s", diff)
	}
	for _, made := range calls {
		header, got := decode(t, made)
		want := record.Header{Version: record.Version, Kind: record.KindBatch, Tenant: testTenant,
			Partition: made.Partition, RulesVersion: rulesVersion}
		if diff := cmp.Diff(want, header, cmpopts.IgnoreFields(record.Header{}, "Weight", "WrittenAt")); diff != "" {
			t.Errorf("partition %d header (-want +got):\n%s", made.Partition, diff)
		}
		if diff := cmp.Diff(spansOfPartition(spans, made.Partition, fourPartitions), got); diff != "" {
			t.Errorf("partition %d spans (-want +got):\n%s", made.Partition, diff)
		}
	}
}

func TestARequestOnOnePartitionOfManyMakesOneRecordThere(t *testing.T) {
	publisher := acking()
	spans := spansOfPartition(spansAcross(requestSpans, 1), lastOfFour, fourPartitions)

	if err := appendWithin(t, newJournal(t, publisher, fourPartitions), callerBudget, spans); err != nil {
		t.Fatalf("Append: %v", err)
	}

	calls := publisher.Calls()
	if len(calls) != 1 || calls[0].Partition != lastOfFour {
		t.Fatalf("published partitions %v, want only %d", partitionsOf(publisher.Calls()), lastOfFour)
	}
	if _, got := decode(t, calls[0]); !cmp.Equal(spans, got) {
		t.Errorf("partition %d spans (-want +got):\n%s", lastOfFour, cmp.Diff(spans, got))
	}
}

func TestTheSameRequestMakesTheSameMessageIDs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publisher := acking()
		journalOf := newJournal(t, publisher, fourPartitions)
		spans := spansAcross(requestSpans, 1)

		first := appendWithin(t, journalOf, callerBudget, spans)
		time.Sleep(time.Minute)
		again := appendWithin(t, journalOf, callerBudget, spans)
		other := appendWithin(t, journalOf, callerBudget, spansAcross(requestSpans, requestSpans+1))

		if err := errors.Join(first, again, other); err != nil {
			t.Fatalf("Append: %v", err)
		}
		ids := idsByPartition(publisher.Calls())
		for partition, got := range ids {
			if len(got) != 3 || got[0] != got[1] || got[0] == got[2] {
				t.Errorf("partition %d message ids %q, want the retry's equal and another request's different",
					partition, got)
			}
		}
	})
}

func idsByPartition(calls []natsjournaltest.Call) map[uint16][]string {
	ids := make(map[uint16][]string)
	for _, made := range calls {
		ids[made.Partition] = append(ids[made.Partition], made.MsgID)
	}
	return ids
}

func TestAnEmptyRequestPublishesNothing(t *testing.T) {
	publisher := acking()
	ctx, cancel := cancelled(t.Context())
	defer cancel()

	err := newJournal(t, publisher, fourPartitions).Append(ctx, nil)

	if err != nil || len(publisher.Calls()) != 0 {
		t.Errorf("Append(nil) = %v after %d publishes, want nil after none", err, len(publisher.Calls()))
	}
}

func TestNoPathAnswersOKWithoutAPubAck(t *testing.T) {
	for reason := range natsjs.Reason(natsjs.ReasonCount) {
		for failing := range uint16(fourPartitions) {
			t.Run(fmt.Sprintf("%s on partition %d", reason, failing), func(t *testing.T) {
				publisher := answering(map[uint16]answer{failing: {fails: true, reason: reason}})
				journalOf := newJournal(t, publisher, fourPartitions)

				err := appendWithin(t, journalOf, callerBudget, spansAcross(requestSpans, 1))

				if diff := cmp.Diff(sentinelsOf(reason), matchedSentinels(err)); diff != "" {
					t.Errorf("partition %d failing: Append = %v, sentinels (-want +got):\n%s", failing, err, diff)
				}
				failure, classified := errors.AsType[*natsjs.PublishError](err)
				if !classified || failure.Reason != reason || !errors.Is(err, errFake) {
					t.Errorf("partition %d failing: Append = %v, want the *PublishError of %s with its cause",
						failing, err, reason)
				}
				if errors.Is(err, ingest.ErrNotAttempted) {
					t.Errorf("partition %d failing: Append = %v says not attempted, but the write was tried", failing, err)
				}
				if got := journalOf.Stats().Failed[reason]; got != 1 {
					t.Errorf("failed[%s] = %d, want 1", reason, got)
				}
			})
		}
	}
}

var ingestSentinels = []error{ingest.ErrOverloaded, ingest.ErrBatchTooLarge, ingest.ErrUnavailable}

func meaningOfReason() map[natsjs.Reason]error {
	return map[natsjs.Reason]error{
		natsjs.ReasonUnexpected:            ingest.ErrUnavailable,
		natsjs.ReasonNoResponders:          ingest.ErrUnavailable,
		natsjs.ReasonTimeout:               ingest.ErrUnavailable,
		natsjs.ReasonDisconnected:          ingest.ErrUnavailable,
		natsjs.ReasonStoreFailed:           ingest.ErrUnavailable,
		natsjs.ReasonInProcess:             ingest.ErrUnavailable,
		natsjs.ReasonInsufficientResources: ingest.ErrUnavailable,
		natsjs.ReasonStreamMismatch:        ingest.ErrUnavailable,
		natsjs.ReasonSealed:                ingest.ErrUnavailable,
		natsjs.ReasonAccountLimits:         ingest.ErrUnavailable,
		natsjs.ReasonStreamFull:            ingest.ErrOverloaded,
		natsjs.ReasonTooLarge:              ingest.ErrUnavailable,
		natsjs.ReasonCanceled:              ingest.ErrUnavailable,
		natsjs.ReasonClosed:                ingest.ErrUnavailable,
	}
}

func sentinelsOf(reason natsjs.Reason) []string {
	meaning, listed := meaningOfReason()[reason]
	if !listed {
		return []string{"reason " + reason.String() + " has no ingest meaning in this test"}
	}
	return []string{meaning.Error()}
}

func TestAFailedPublishReadsInTheLogAsThePublisherSaidIt(t *testing.T) {
	for reason := range natsjs.Reason(natsjs.ReasonCount) {
		t.Run(reason.String(), func(t *testing.T) {
			publisher := answering(map[uint16]answer{0: {fails: true, reason: reason}})
			said := (&natsjs.PublishError{Reason: reason, Cause: errFake}).Error()

			err := appendWithin(t, newJournal(t, publisher, onePartition), callerBudget, spansAcross(1, 1))

			got := err.Error()
			if !strings.HasSuffix(got, said) || strings.Contains(got, "\n") || strings.Contains(got, sentinelsOf(reason)[0]) {
				t.Errorf("Append = %q, want one line ending in %q, without the ingest meaning", got, said)
			}
		})
	}
}

func matchedSentinels(err error) []string {
	var matched []string
	for _, sentinel := range ingestSentinels {
		if errors.Is(err, sentinel) {
			matched = append(matched, sentinel.Error())
		}
	}
	return matched
}

func TestTheMostFinalFailureDecidesTheAnswer(t *testing.T) {
	unavailable := answer{fails: true, reason: natsjs.ReasonNoResponders}
	full := answer{fails: true, reason: natsjs.ReasonStreamFull}
	tooLarge := answer{fails: true, reason: natsjs.ReasonTooLarge, after: answerDelay}
	tests := []struct {
		name    string
		args    map[uint16]answer
		wantErr error
	}{
		{name: "every record acknowledged, one a duplicate", args: map[uint16]answer{1: {duplicate: true}}},
		{name: "unavailable only", args: map[uint16]answer{0: unavailable, 2: unavailable},
			wantErr: ingest.ErrUnavailable},
		{name: "overloaded over unavailable", args: map[uint16]answer{0: unavailable, 3: full},
			wantErr: ingest.ErrOverloaded},
		{name: "a server that refuses the size is unavailable, not too large", args: map[uint16]answer{0: unavailable,
			3: tooLarge}, wantErr: ingest.ErrUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				err := appendWithin(t, newJournal(t, answering(tt.args), fourPartitions), callerBudget,
					spansAcross(requestSpans, 1))

				if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil) != (err == nil) {
					t.Errorf("Append = %v, want %v", err, tt.wantErr)
				}
			})
		})
	}
}

func TestACallerWhoGivesUpGetsItsOwnCancelNotUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{0: {hang: true}}), onePartition)
		ctx, cancel := context.WithCancel(t.Context())
		stop := time.AfterFunc(answerDelay/2, cancel)
		defer stop.Stop()

		err := journalOf.Append(ctx, spansAcross(requestSpans, 1))

		if !errors.Is(err, context.Canceled) || errors.Is(err, ingest.ErrUnavailable) {
			t.Errorf("Append = %v, want the plain cancel", err)
		}
		if got := journalOf.Stats().Interrupted; got != 1 {
			t.Errorf("interrupted = %d, want 1", got)
		}
	})
}

func TestEveryRecordAcknowledgedIsOKThoughTheCallerGaveUpMeanwhile(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	journalOf := newJournal(t, answering(map[uint16]answer{0: {then: cancel}}), onePartition)

	err := journalOf.Append(ctx, spansAcross(requestSpans, 1))

	if err != nil || journalOf.Stats().Interrupted != 0 {
		t.Errorf("Append = %v, interrupted %d; want nil and none", err, journalOf.Stats().Interrupted)
	}
}

func TestACallerAlreadyGoneIsAnsweredWithItsOwnErrorWithoutAPublish(t *testing.T) {
	tests := []struct {
		name    string
		args    func(context.Context) (context.Context, context.CancelFunc)
		wantErr error
	}{
		{name: "cancelled", args: cancelled, wantErr: context.Canceled},
		{name: "deadline passed", args: func(parent context.Context) (context.Context, context.CancelFunc) {
			return context.WithDeadline(parent, time.Now().Add(-time.Second))
		}, wantErr: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			publisher := acking()
			journalOf := newJournal(t, publisher, onePartition)
			ctx, cancel := tt.args(t.Context())
			defer cancel()

			err := journalOf.Append(ctx, spansAcross(requestSpans, 1))

			if !errors.Is(err, tt.wantErr) || errors.Is(err, ingest.ErrUnavailable) || len(publisher.Calls()) != 0 {
				t.Errorf("Append = %v after %d publishes, want %v after none", err, len(publisher.Calls()), tt.wantErr)
			}
		})
	}
}

func cancelled(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return ctx, cancel
}

func TestThePublishDeadlineLeavesTheCallerTimeToHearTheAnswer(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want time.Duration
	}{
		{name: "no deadline", want: publishTimeout},
		{name: "a long deadline", args: callerBudget, want: publishTimeout},
		{name: "a second left", args: time.Second, want: time.Second - reserve},
		{name: "just enough left", args: doomedAt + time.Millisecond, want: doomedAt + time.Millisecond - reserve},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				publisher := acking()
				ctx, cancel := withBudget(t.Context(), tt.args)
				defer cancel()
				options := optionsOf(topologyOf(onePartition, oneReplica))
				options.Clock = clock.System{}
				journalOf := natsjournaltest.Open(t, publisher, options)

				if err := journalOf.Append(ctx, spansAcross(1, 1)); err != nil {
					t.Fatalf("Append: %v", err)
				}

				if budget := time.Until(publisher.Calls()[0].Deadline); budget != tt.want {
					t.Errorf("publish budget %s, want %s", budget, tt.want)
				}
			})
		})
	}
}

func withBudget(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget == 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, budget)
}

func TestAPublishThatRunsOutOfItsBudgetIsUnavailableBeforeTheCallersDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{0: {hang: true}}), onePartition)
		started := time.Now()

		err := appendWithin(t, journalOf, time.Second, spansAcross(1, 1))

		if !errors.Is(err, ingest.ErrUnavailable) {
			t.Errorf("Append = %v, want ErrUnavailable", err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Append = %v also matches the caller's own deadline, which has not passed", err)
		}
		if strings.Contains(err.Error(), "\n") {
			t.Errorf("Append = %q, want one line in the log", err)
		}
		if took := time.Since(started); took != time.Second-reserve {
			t.Errorf("answered after %s, want %s of a 1s deadline", took, time.Second-reserve)
		}
	})
}

func TestAFullPartitionOutranksAHungOneAtThePublishDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{
			0: {fails: true, reason: natsjs.ReasonStreamFull},
			3: {hang: true},
		}), fourPartitions)
		started := time.Now()

		err := appendWithin(t, journalOf, time.Second, spansAcross(requestSpans, 1))

		if !errors.Is(err, ingest.ErrOverloaded) {
			t.Errorf("Append = %v, want ErrOverloaded", err)
		}
		if took := time.Since(started); took != time.Second-reserve {
			t.Errorf("answered after %s, want %s", took, time.Second-reserve)
		}
	})
}

func TestACallerWhoGivesUpOnManyPartitionsGetsItsOwnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hung := answer{hang: true}
		journalOf := newJournal(t, answering(map[uint16]answer{0: hung, 1: hung, 2: hung, 3: hung}), fourPartitions)
		ctx, cancel := context.WithCancel(t.Context())
		stop := time.AfterFunc(answerDelay/2, cancel)
		defer stop.Stop()

		err := journalOf.Append(ctx, spansAcross(requestSpans, 1))

		if !errors.Is(err, context.Canceled) || errors.Is(err, ingest.ErrUnavailable) {
			t.Errorf("Append = %v, want the plain cancel", err)
		}
	})
}

func TestTooLittleTimeLeftIsRefusedBeforeAnythingIsPublished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publisher := acking()
		journalOf := newJournal(t, publisher, onePartition)

		err := appendWithin(t, journalOf, doomedAt, spansAcross(1, 1))

		if !errors.Is(err, ingest.ErrUnavailable) || !errors.Is(err, ingest.ErrNotAttempted) ||
			len(publisher.Calls()) != 0 || strings.Contains(err.Error(), "\n") {
			t.Errorf("Append = %q after %d publishes, want ErrUnavailable, not attempted, one line, after none",
				err, len(publisher.Calls()))
		}
		if stats := journalOf.Stats(); stats.Doomed != 1 || stats.Append != (journal.Histogram{}) {
			t.Errorf("doomed %d, append latencies %v; want 1 and none: a refused request is not a fast one",
				stats.Doomed, stats.Append)
		}
	})
}

func TestPartitionsArePublishedInParallel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := answer{after: answerDelay}
		journalOf := newJournal(t, answering(map[uint16]answer{0: slow, 1: slow, 2: slow, 3: slow}), fourPartitions)
		started := time.Now()

		if err := appendWithin(t, journalOf, callerBudget, spansAcross(requestSpans, 1)); err != nil {
			t.Fatalf("Append: %v", err)
		}

		if took := time.Since(started); took != answerDelay {
			t.Errorf("four partitions took %s, want %s", took, answerDelay)
		}
	})
}

func TestABatchTooLargeForOneRecordIsRefusedWithoutItsPublish(t *testing.T) {
	publisher := acking()
	huge := spanOn(1)
	huge.Operation.Name = strings.Repeat("x", record.MaxRecordBytes)
	spans := []span.Span{spanOn(0), huge}

	journalOf := newJournal(t, publisher, twoPartitions)

	err := appendWithin(t, journalOf, callerBudget, spans)

	if !errors.Is(err, ingest.ErrBatchTooLarge) || !errors.Is(err, record.ErrTooLarge) || strings.Contains(err.Error(), "\n") {
		t.Errorf("Append = %q, want ErrBatchTooLarge in one line", err)
	}
	if diff := cmp.Diff([]uint16{0}, partitionsOf(publisher.Calls())); diff != "" {
		t.Errorf("published partitions (-want +got):\n%s", diff)
	}
	if got := journalOf.Stats().EncodeTooLarge; got != 1 {
		t.Errorf("encode too large = %d, want 1: a batch refused before its publish must still be counted", got)
	}
}

func TestCloseWaitsForAppendsInFlightAndRefusesNewOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publisher := answering(map[uint16]answer{0: {after: answerDelay}})
		journalOf := newJournal(t, publisher, onePartition)
		var appends sync.WaitGroup
		var inFlight error
		appends.Go(func() {
			inFlight = appendWithin(t, journalOf, callerBudget, spansAcross(1, 1))
		})
		synctest.Wait()
		started := time.Now()

		closeErr := journalOf.Close(t.Context())
		appends.Wait()

		if closeErr != nil || inFlight != nil {
			t.Fatalf("Close = %v, the append in flight = %v; want both nil", closeErr, inFlight)
		}
		if took := time.Since(started); took != answerDelay {
			t.Errorf("Close returned after %s, the append in flight needed %s", took, answerDelay)
		}
		late := appendWithin(t, journalOf, callerBudget, spansAcross(1, 2))
		if !errors.Is(late, ingest.ErrUnavailable) || !errors.Is(late, ingest.ErrNotAttempted) ||
			len(publisher.Calls()) != 1 || journalOf.Stats().Closing != 1 {
			t.Errorf("Append after Close = %v after %d publishes, want ErrUnavailable and no publish", late,
				len(publisher.Calls()))
		}
	})
}

func TestCloseGivesUpWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{0: {hang: true}}), onePartition)
		var appends sync.WaitGroup
		appends.Go(func() {
			if err := appendWithin(t, journalOf, callerBudget, spansAcross(1, 1)); !errors.Is(err, ingest.ErrUnavailable) {
				t.Errorf("the hung append = %v, want ErrUnavailable at its publish timeout", err)
			}
		})
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), answerDelay)
		defer cancel()

		err := journalOf.Close(ctx)

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want DeadlineExceeded", err)
		}
		appends.Wait()
		if err := journalOf.Close(t.Context()); err != nil {
			t.Errorf("Close again after the append ended = %v", err)
		}
	})
}

func TestStatsCountEveryPublishAndAppend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{
			0: {after: 3 * time.Millisecond},
			1: {after: 30 * time.Millisecond, duplicate: true},
			2: {after: 300 * time.Millisecond, fails: true, reason: natsjs.ReasonStreamFull},
		}), fourPartitions)

		if err := appendWithin(t, journalOf, callerBudget, spansAcross(requestSpans, 1)); err == nil {
			t.Fatal("Append with a full partition succeeded")
		}

		want := journal.Stats{Published: 2, Duplicates: 1}
		want.Failed[natsjs.ReasonStreamFull] = 1
		want.PubAck[bucketOf(t, 0)] = 1
		want.PubAck[bucketOf(t, 3*time.Millisecond)] = 1
		want.PubAck[bucketOf(t, 30*time.Millisecond)] = 1
		want.Append[bucketOf(t, 300*time.Millisecond)] = 1
		if diff := cmp.Diff(want, journalOf.Stats()); diff != "" {
			t.Errorf("stats (-want +got):\n%s", diff)
		}
	})
}

func TestEveryRequestIsCountedOnce(t *testing.T) {
	const giveUpAfter = 30 * time.Millisecond
	tooLarge := spanOn(0)
	tooLarge.Operation.Name = strings.Repeat("x", record.MaxRecordBytes)
	type args struct {
		answer answer
		within time.Duration
		cancel bool
		span   span.Span
	}
	tests := []struct {
		name string
		args args
		want func(stats *journal.Stats)
	}{
		{
			name: "acknowledged",
			args: args{
				within: callerBudget,
				span:   spanOn(0),
			},
			want: func(stats *journal.Stats) {
				stats.Published = 1
				stats.PubAck[bucketOf(t, 0)] = 1
			},
		},
		{
			name: "refused fast",
			args: args{
				answer: answer{
					fails:  true,
					reason: natsjs.ReasonNoResponders,
				},
				within: callerBudget,
				span:   spanOn(0),
			},
			want: func(stats *journal.Stats) {
				stats.Failed[natsjs.ReasonNoResponders] = 1
			},
		},
		{
			name: "cancelled while publishing",
			args: args{
				answer: answer{
					hang: true,
				},
				within: callerBudget,
				cancel: true,
				span:   spanOn(0),
			},
			want: func(stats *journal.Stats) {
				stats.Interrupted = 1
			},
		},
		{
			name: "timed out",
			args: args{
				answer: answer{
					hang: true,
				},
				within: callerBudget,
				span:   spanOn(0),
			},
			want: func(stats *journal.Stats) {
				stats.Failed[natsjs.ReasonTimeout] = 1
				stats.PubAck[bucketOf(t, publishTimeout)] = 1
			},
		},
		{
			name: "too large to encode",
			args: args{
				within: callerBudget,
				span:   tooLarge,
			},
			want: func(stats *journal.Stats) {
				stats.EncodeTooLarge = 1
			},
		},
		{
			name: "too little time left",
			args: args{
				within: doomedAt,
				span:   spanOn(0),
			},
			want: func(stats *journal.Stats) {
				stats.Doomed = 1
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				journalOf := newJournal(t, answering(map[uint16]answer{
					0: tt.args.answer,
				}), onePartition)
				ctx, cancel := context.WithTimeout(t.Context(), tt.args.within)
				defer cancel()
				if tt.args.cancel {
					defer time.AfterFunc(giveUpAfter, cancel).Stop()
				}

				err := journalOf.Append(ctx, []span.Span{tt.args.span})

				var want journal.Stats
				tt.want(&want)
				if accepted := err == nil; accepted != (want.Published == 1) {
					t.Errorf("Append = %v, want an error exactly when nothing is acknowledged", err)
				}
				if diff := cmp.Diff(want, journalOf.Stats(), cmpopts.IgnoreFields(journal.Stats{}, "Append")); diff != "" {
					t.Errorf("stats (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAFailureThePublisherDidNotClassifyIsCountedAsUnexpected(t *testing.T) {
	tests := []struct {
		name string
		args answer
		want []string
	}{
		{name: "a plain error", args: answer{plain: true}, want: []string{ingest.ErrUnavailable.Error()}},
		{name: "a plain error that has its ingest meaning", args: answer{plain: true, meaning: ingest.ErrOverloaded},
			want: []string{ingest.ErrOverloaded.Error()}},
		{name: "a reason out of range", args: answer{fails: true, reason: natsjs.Reason(natsjs.ReasonCount)},
			want: []string{ingest.ErrUnavailable.Error()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			journalOf := newJournal(t, answering(map[uint16]answer{0: tt.args}), onePartition)

			err := appendWithin(t, journalOf, callerBudget, spansAcross(1, 1))

			if diff := cmp.Diff(tt.want, matchedSentinels(err)); diff != "" {
				t.Errorf("Append = %v, sentinels (-want +got):\n%s", err, diff)
			}
			stats := journalOf.Stats()
			if stats.Published != 0 || stats.Failed[natsjs.ReasonUnexpected] != 1 {
				t.Errorf("published %d, unexpected %d; want 0 and 1", stats.Published, stats.Failed[natsjs.ReasonUnexpected])
			}
		})
	}
}

func TestADecoratedPublisherKeepsTheFinalMeaningOfItsReason(t *testing.T) {
	type args struct {
		reason natsjs.Reason
		added  error
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{name: "unavailable around a full stream", args: args{reason: natsjs.ReasonStreamFull, added: ingest.ErrUnavailable},
			want: []string{ingest.ErrOverloaded.Error(), ingest.ErrUnavailable.Error()}},
		{name: "unavailable around a server that refuses the size", args: args{reason: natsjs.ReasonTooLarge,
			added: ingest.ErrUnavailable}, want: []string{ingest.ErrUnavailable.Error()}},
		{name: "overloaded around a server that refuses the size", args: args{reason: natsjs.ReasonTooLarge,
			added: ingest.ErrOverloaded}, want: []string{ingest.ErrOverloaded.Error()}},
		{name: "unavailable around a lost quorum", args: args{reason: natsjs.ReasonNoResponders, added: ingest.ErrUnavailable},
			want: []string{ingest.ErrUnavailable.Error()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			decorated := answer{plain: true, fails: true, reason: tt.args.reason, meaning: tt.args.added}

			err := appendWithin(t, newJournal(t, answering(map[uint16]answer{0: decorated}), onePartition),
				callerBudget, spansAcross(1, 1))

			if diff := cmp.Diff(tt.want, matchedSentinels(err)); diff != "" {
				t.Errorf("Append = %v, sentinels (-want +got):\n%s", err, diff)
			}
		})
	}
}

func TestCloseCalledAgainShareOneWaiterAndReportsADrainedJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journalOf := newJournal(t, answering(map[uint16]answer{0: {after: answerDelay}}), onePartition)
		var appends sync.WaitGroup
		appends.Go(func() {
			if err := appendWithin(t, journalOf, callerBudget, spansAcross(1, 1)); err != nil {
				t.Errorf("the append in flight = %v", err)
			}
		})
		synctest.Wait()
		for range concurrentCalls {
			expired, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			if err := journalOf.Close(expired); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close while the append runs = %v, want DeadlineExceeded", err)
			}
			cancel()
		}
		appends.Wait()
		synctest.Wait()
		over, cancel := context.WithCancel(t.Context())
		cancel()

		if err := journalOf.Close(over); err != nil {
			t.Errorf("Close of a drained journal with its context over = %v, want nil", err)
		}
	})
}

func TestLatencyBoundsStrictlyIncrease(t *testing.T) {
	bounds := journal.LatencyBounds()
	previous := time.Duration(0)
	for index, bound := range bounds {
		if bound <= previous {
			t.Errorf("bound %d = %s after %s, want strictly increasing and above zero", index, bound, previous)
		}
		previous = bound
	}
}

func bucketOf(t *testing.T, took time.Duration) int {
	t.Helper()
	bounds := journal.LatencyBounds()
	for bucket, bound := range bounds {
		if took <= bound {
			return bucket
		}
	}
	return len(bounds)
}

func TestConcurrentAppendsAreEachAnsweredOnTheirOwn(t *testing.T) {
	publisher := acking()
	journalOf := newJournal(t, publisher, fourPartitions)
	errs := make([]error, concurrentCalls)
	var appends sync.WaitGroup
	for index := range concurrentCalls {
		appends.Go(func() {
			errs[index] = appendWithin(t, journalOf, callerBudget, spansAcross(requestSpans, uint64(index*requestSpans+1)))
		})
	}
	appends.Wait()

	if err := errors.Join(errs...); err != nil {
		t.Fatalf("Append: %v", err)
	}
	calls := publisher.Calls()
	if got := journalOf.Stats().Published; got != uint64(len(calls)) {
		t.Errorf("published = %d, the stream got %d", got, len(calls))
	}
	for _, made := range calls {
		if _, spans := decode(t, made); len(spans) == 0 {
			t.Errorf("partition %d got an empty record", made.Partition)
		}
	}
}

func TestATenantTheRecordsCannotCarryIsRefusedNamingItsField(t *testing.T) {
	options := optionsOf(topologyOf(fourPartitions, oneReplica))
	options.Tenant = "Tenant_A"

	err := options.Validate()

	if !errors.Is(err, record.ErrInvalidTenant) {
		t.Fatalf("Validate = %v, want %v", err, record.ErrInvalidTenant)
	}
	difftest.Assert(t, "refusals", []string{
		`journal.Tenant: journal record tenant invalid: ` +
			`"Tenant_A" is not a DNS label of at most 63 bytes`,
	}, fielderrtest.Render(err))
}
