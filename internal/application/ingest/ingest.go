package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync/atomic"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

var (
	ErrOverloaded    = errors.New("span journal overloaded")
	ErrBatchTooLarge = errors.New("batch exceeds span journal capacity")
	ErrUnavailable   = errors.New("span journal unavailable")
	ErrNotAttempted  = errors.New("span journal did not attempt the write")
	ErrNoRecords     = errors.New("accept command counts spans but carries no records")
	ErrBatchPanicked = errors.New("normalising the batch panicked")
	ErrNoNormalizer  = errors.New("accepting batches needs an operation normalizer")
)

const MaxReasons = 16

type notAttemptedError struct {
	cause error
}

func (n *notAttemptedError) Error() string {
	return cmp.Or(n.cause, ErrNotAttempted).Error()
}

func (n *notAttemptedError) Unwrap() []error {
	if n.cause == nil {
		return []error{ErrUnavailable, ErrNotAttempted}
	}
	return []error{ErrUnavailable, ErrNotAttempted, n.cause}
}

func NotAttempted(cause error) error {
	return &notAttemptedError{
		cause: cause,
	}
}

type SpanJournal interface {
	Append(ctx context.Context, spans []span.Span) error
}

type AcceptCommand struct {
	SpanCount int
	Records   iter.Seq2[resource.Resource, *Record]
}

type Record struct {
	Fields span.Fields
	Facts  operation.Facts
}

type AcceptResult struct {
	Accepted int
	Rejected int
	Reasons  []string
}

func (r *AcceptResult) reject(err error) {
	r.Rejected++
	if len(r.Reasons) >= MaxReasons {
		return
	}
	if reason := err.Error(); !slices.Contains(r.Reasons, reason) {
		r.Reasons = append(r.Reasons, reason)
	}
}

type Stats struct {
	AcceptedSpans       int64
	RejectedSpans       int64
	OverloadedResponses int64
	TooLargeResponses   int64
	EmptyRequests       int64
}

type AcceptBatch struct {
	journal    SpanJournal
	normalizer *operation.Normalizer
	accepted   atomic.Int64
	rejected   atomic.Int64
	overloaded atomic.Int64
	tooLarge   atomic.Int64
	empty      atomic.Int64
}

func NewAcceptBatch(journal SpanJournal, normalizer *operation.Normalizer) (*AcceptBatch, error) {
	if normalizer == nil {
		return nil, ErrNoNormalizer
	}
	return &AcceptBatch{
		journal:    journal,
		normalizer: normalizer,
	}, nil
}

func (a *AcceptBatch) Execute(ctx context.Context, command AcceptCommand) (AcceptResult, error) {
	if command.Records == nil {
		return AcceptResult{}, a.acceptMissing(command)
	}
	valid, result, err := a.partitionGuarded(command)
	if err != nil {
		return AcceptResult{}, err
	}
	if err := a.enqueue(ctx, valid); err != nil {
		return AcceptResult{}, err
	}
	a.accepted.Add(int64(result.Accepted))
	a.rejected.Add(int64(result.Rejected))
	return result, nil
}

func (a *AcceptBatch) acceptMissing(command AcceptCommand) error {
	if command.SpanCount != 0 {
		return fmt.Errorf("%w: %d counted", ErrNoRecords, command.SpanCount)
	}
	a.empty.Add(1)
	return nil
}

func (a *AcceptBatch) enqueue(ctx context.Context, valid []span.Span) error {
	if len(valid) == 0 {
		a.empty.Add(1)
		return nil
	}
	if err := a.journal.Append(ctx, fitted(valid)); err != nil {
		a.countFailure(err)
		return fmt.Errorf("accept batch of %d spans: %w", len(valid), err)
	}
	return nil
}

func (a *AcceptBatch) countFailure(err error) {
	switch {
	case errors.Is(err, ErrBatchTooLarge):
		a.tooLarge.Add(1)
	case errors.Is(err, ErrOverloaded):
		a.overloaded.Add(1)
	}
}

func (a *AcceptBatch) Stats() Stats {
	return Stats{
		AcceptedSpans:       a.accepted.Load(),
		RejectedSpans:       a.rejected.Load(),
		OverloadedResponses: a.overloaded.Load(),
		TooLargeResponses:   a.tooLarge.Load(),
		EmptyRequests:       a.empty.Load(),
	}
}

type BatchPanicError struct {
	Panic *recovery.PanicError
}

func (b *BatchPanicError) Error() string {
	return ErrBatchPanicked.Error() + ": " + b.Panic.Error()
}

func (b *BatchPanicError) Unwrap() []error {
	return []error{
		ErrBatchPanicked,
		b.Panic,
	}
}

func (a *AcceptBatch) partitionGuarded(command AcceptCommand) (valid []span.Span, result AcceptResult, err error) {
	defer asBatchPanic(&err)
	defer recovery.Catch(&err)
	valid, result = a.partition(command)
	return valid, result, nil
}

func asBatchPanic(err *error) {
	if caught, found := errors.AsType[*recovery.PanicError](*err); found {
		*err = &BatchPanicError{
			Panic: caught,
		}
	}
}

func (a *AcceptBatch) partition(command AcceptCommand) ([]span.Span, AcceptResult) {
	valid := make([]span.Span, 0, max(command.SpanCount, 0))
	names := make(operation.Names)
	var result AcceptResult
	for source, record := range command.Records {
		a.nameOperation(source, record, names)
		accepted, err := span.New(source, &record.Fields)
		if err != nil {
			result.reject(err)
			continue
		}
		valid = append(valid, accepted)
	}
	result.Accepted = len(valid)
	return valid, result
}

func (a *AcceptBatch) nameOperation(source resource.Resource, record *Record, names operation.Names) {
	if record.Fields.Kind != kind.Client && record.Fields.Kind != kind.Server {
		return
	}
	record.Fields.Operation = a.normalizer.NormalizeShared(source.ServiceRef(), &record.Facts, names)
}

func fitted(valid []span.Span) []span.Span {
	if len(valid) > cap(valid)/2 {
		return valid
	}
	return slices.Clone(valid)
}
