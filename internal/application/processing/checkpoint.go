package processing

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

var (
	ErrNoCheckpoint   = errors.New("no checkpoint for partition")
	ErrCheckpointBusy = errors.New("previous checkpoint is still uploading")
	errNoWriter       = errors.New("checkpoint store began no writer")
	errSpoolLeft      = errors.New("checkpoint spool left behind")
)

type CheckpointMeta struct {
	Position          Position
	ReceivedAt        time.Time
	StreamCreated     time.Time
	Epoch             uint64
	CheckpointVersion uint32
	RecordVersion     uint8
	LimitsHash        uint64
	RulesHash         uint32
	Continuity        topology.Continuity
}

type CheckpointWriter interface {
	io.Writer
	Close() error
	Abort() error
}

type checkpointSink interface {
	Begin(ctx context.Context, meta *CheckpointMeta) (CheckpointWriter, error)
	BeginOnStop(ctx context.Context, meta *CheckpointMeta) (CheckpointWriter, error)
	CommittedThrough() uint64
}

type writerOpener func(ctx context.Context, meta *CheckpointMeta) (CheckpointWriter, error)

type checkpointSave func(ctx context.Context, builder *topology.Builder, now time.Time) error

type CheckpointStep uint8

const (
	CheckpointBegin CheckpointStep = iota
	CheckpointWrite
	CheckpointClose
	CheckpointSteps
)

func (s CheckpointStep) String() string {
	return [CheckpointSteps]string{
		CheckpointBegin: "begin",
		CheckpointWrite: "write",
		CheckpointClose: "close",
	}[s]
}

type CheckpointStats struct {
	Failed         [CheckpointSteps]uint64
	AppliedThrough uint64
	Unsecured      FirstUnsecured
}

type checkpointCounters struct {
	mu    sync.Mutex
	stats CheckpointStats
}

func (c *checkpointCounters) record(step CheckpointStep, err error) {
	if err == nil || errors.Is(err, ErrCheckpointBusy) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats.Failed[step]++
}

func (c *checkpointCounters) read() CheckpointStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

type checkpointer struct {
	sink       checkpointSink
	interval   time.Duration
	next       time.Time
	through    Position
	receivedAt time.Time
	counters   checkpointCounters
	secured    securedProgress
}

func newCheckpointer(sink checkpointSink, interval time.Duration) *checkpointer {
	created := &checkpointer{
		sink:     sink,
		interval: interval,
	}
	created.secured.startAfter(created.committed())
	return created
}

func (c *checkpointer) committed() uint64 {
	if c.interval == 0 {
		return 0
	}
	return c.sink.CommittedThrough()
}

func (c *checkpointer) stats() CheckpointStats {
	committed := c.committed()
	stats := c.counters.read()
	stats.AppliedThrough = c.secured.appliedThrough.Load()
	stats.Unsecured = c.secured.work.Load().first(committed)
	return stats
}

func (c *checkpointer) start(now time.Time) {
	c.next = now.Add(c.interval)
}

func (c *checkpointer) applied(delivery Delivery, now time.Time) {
	c.secured.applied(delivery, now)
	c.through, c.receivedAt = delivery.Position(), delivery.Batch().ReceivedAt
}

func (c *checkpointer) due(now time.Time) bool {
	return c.interval > 0 && c.secured.unwritten() && reached(now, c.next, c.interval)
}

func (c *checkpointer) pendingAtStop() bool {
	return c.interval > 0 && c.secured.unwritten()
}

func (c *checkpointer) periodic(
	ctx context.Context,
	builder *topology.Builder,
	now time.Time,
) error {
	return c.write(ctx, builder, now, c.sink.Begin)
}

func (c *checkpointer) onStop(
	ctx context.Context,
	builder *topology.Builder,
	now time.Time,
) error {
	return c.write(ctx, builder, now, c.sink.BeginOnStop)
}

func (c *checkpointer) write(
	ctx context.Context,
	builder *topology.Builder,
	now time.Time,
	open writerOpener,
) error {
	c.next = now.Add(c.interval)
	step, err := c.save(ctx, builder, open)
	if canceledByCaller(ctx, err) && !errors.Is(err, errSpoolLeft) {
		return err
	}
	c.counters.record(step, err)
	if err == nil {
		c.secured.spooled(c.through.Sequence, c.sink.CommittedThrough())
	}
	return err
}

func (c *checkpointer) save(
	ctx context.Context,
	builder *topology.Builder,
	open writerOpener,
) (CheckpointStep, error) {
	writer, err := c.writer(ctx, builder, open)
	if err != nil {
		return CheckpointBegin, err
	}
	if err := builder.WriteCheckpoint(writer); err != nil {
		return CheckpointWrite, errors.Join(
			fmt.Errorf("write checkpoint through %d: %w", c.through.Sequence, err),
			leftSpool(writer.Abort()),
		)
	}
	if err := writer.Close(); err != nil {
		return CheckpointClose, fmt.Errorf("close checkpoint through %d: %w", c.through.Sequence, err)
	}
	return CheckpointClose, nil
}

func (c *checkpointer) writer(
	ctx context.Context,
	builder *topology.Builder,
	open writerOpener,
) (CheckpointWriter, error) {
	writer, err := open(ctx, &CheckpointMeta{
		Position:   c.through,
		ReceivedAt: c.receivedAt,
		Continuity: builder.Continuity(),
	})
	if err := checkedBegin(writer, err); err != nil {
		return nil, fmt.Errorf("begin checkpoint through %d: %w", c.through.Sequence, err)
	}
	return writer, nil
}

func checkedBegin(writer CheckpointWriter, err error) error {
	switch {
	case err != nil && writer != nil:
		return errors.Join(err, leftSpool(writer.Abort()))
	case err == nil && writer == nil:
		return errNoWriter
	}
	return err
}

func leftSpool(abortErr error) error {
	if abortErr == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", errSpoolLeft, abortErr)
}

func reached(now, deadline time.Time, period time.Duration) bool {
	return !now.Before(deadline) || deadline.Sub(now) > period
}
