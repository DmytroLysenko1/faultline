package journal_test

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/samber/lo"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal/natsjournaltest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	testTenant     = "tenant-a"
	publishTimeout = 2 * time.Second
	rulesVersion   = 7
	onePartition   = 1
	twoPartitions  = 2
	fourPartitions = 4
	maxFootprint   = int64(1) << 40
	oneReplica     = 1
	firstVersion   = 1
	dedupWindow    = 5 * time.Minute
	reserve        = 100 * time.Millisecond
	doomedAt       = 150 * time.Millisecond
)

var errFake = errors.New("fake publish failure")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func topologyOf(partitions, replicas int) natsjs.Topology {
	return natsjs.Topology{
		Partitions:           partitions,
		Replicas:             replicas,
		MaxBytesPerPartition: natsjs.MaxMessageBytes,
		DuplicateWindow:      dedupWindow,
		Compression:          natsjs.CompressionNone,
		ConfigVersion:        firstVersion,
	}
}

func optionsOf(topology natsjs.Topology) *journal.Options {
	return &journal.Options{
		Tenant:         testTenant,
		Topology:       topology,
		RulesVersion:   rulesVersion,
		PublishTimeout: publishTimeout,
		Clock:          clock.System{},
	}
}

func newJournal(t *testing.T, publisher *natsjournaltest.Publisher, partitions int) *journal.Journal {
	t.Helper()
	return natsjournaltest.Open(t, publisher, optionsOf(topologyOf(partitions, oneReplica)))
}

func traceOf(n uint64) ids.TraceID {
	var trace ids.TraceID
	binary.BigEndian.PutUint64(trace[:8], n*0x9e3779b97f4a7c15|1)
	binary.BigEndian.PutUint64(trace[8:], n)
	return trace
}

func spanOf(trace ids.TraceID, n uint64) span.Span {
	var id ids.SpanID
	binary.BigEndian.PutUint64(id[:], n)
	return span.Span{
		Service: resource.ServiceRef{Namespace: "shop", Name: "checkout"},
		TraceID: trace,
		SpanID:  id,
	}
}

func spanOn(partition uint16) span.Span {
	n := uint64(1)
	for record.PartitionOf(traceOf(n), twoPartitions) != partition {
		n++
	}
	return spanOf(traceOf(n), n)
}

func spansAcross(count int, first uint64) []span.Span {
	return lo.Times(count, func(index int) span.Span {
		n := first + uint64(index)
		return spanOf(traceOf(n), n)
	})
}

func spansOfPartition(spans []span.Span, partition uint16, partitions int) []span.Span {
	return lo.Filter(spans, func(observed span.Span, _ int) bool {
		return record.PartitionOf(observed.TraceID, partitions) == partition
	})
}

type answer struct {
	after     time.Duration
	hang      bool
	duplicate bool
	fails     bool
	reason    natsjs.Reason
	then      func()
	plain     bool
	meaning   error
}

func (a answer) failure() error {
	if !a.fails {
		return errFake
	}
	return &natsjs.PublishError{Reason: a.reason, Cause: errFake}
}

func acking() *natsjournaltest.Publisher {
	return answering(map[uint16]answer{})
}

func answering(answers map[uint16]answer) *natsjournaltest.Publisher {
	return &natsjournaltest.Publisher{
		Answer: func(ctx context.Context, partition uint16) (bool, error) {
			return answers[partition].given(ctx)
		},
	}
}

func (a answer) given(ctx context.Context) (bool, error) {
	if err := wait(ctx, a); err != nil {
		return false, err
	}
	if a.then != nil {
		a.then()
	}
	if a.plain {
		return false, errors.Join(a.meaning, a.failure())
	}
	if a.fails {
		return false, a.failure()
	}
	return a.duplicate, nil
}

func wait(ctx context.Context, reply answer) error {
	if !reply.hang && reply.after == 0 {
		return nil
	}
	var elapsed <-chan time.Time
	if !reply.hang {
		timer := time.NewTimer(reply.after)
		defer timer.Stop()
		elapsed = timer.C
	}
	select {
	case <-elapsed:
		return nil
	case <-ctx.Done():
		return interrupted(ctx.Err())
	}
}

func interrupted(err error) error {
	if errors.Is(err, context.Canceled) {
		return &natsjs.PublishError{Reason: natsjs.ReasonCanceled, Cause: err}
	}
	return &natsjs.PublishError{Reason: natsjs.ReasonTimeout, Cause: err}
}

func partitionsOf(calls []natsjournaltest.Call) []uint16 {
	var partitions []uint16
	for _, made := range calls {
		partitions = append(partitions, made.Partition)
	}
	slices.Sort(partitions)
	return partitions
}

func decode(t *testing.T, made natsjournaltest.Call) (record.Header, []span.Span) {
	t.Helper()
	header, err := record.ReadHeader(made.Data, made.Partition, maxFootprint)
	if err != nil {
		t.Fatalf("partition %d: ReadHeader: %v", made.Partition, err)
	}
	spans, err := record.Decode(made.Data, header)
	if err != nil {
		t.Fatalf("partition %d: Decode: %v", made.Partition, err)
	}
	return header, spans
}

func appendWithin(t *testing.T, journalOf *journal.Journal, within time.Duration, spans []span.Span) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	return journalOf.Append(ctx, spans)
}
