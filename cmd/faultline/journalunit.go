package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

const (
	layerJournal      = "journal"
	stageAwaitStreams = "journal/await_streams"
	stageJournalOpen  = "journal/open"

	eventWaitPrefix  = "nats."
	eventStreamNotes = "nats.stream_notes"

	verifyBudget = 2 * time.Second
	verifyPause  = time.Second
)

type connSource interface {
	conns() *natsjs.Conn
}

type journalUnit struct {
	source  connSource
	mode    natsjs.VerifyMode
	options journal.Options
	phases  phaseLog
	logger  *slog.Logger
	publish atomic.Pointer[natsjs.Link]
	journal *journal.Journal
}

func journalLayer(
	source connSource,
	mode natsjs.VerifyMode,
	options *journal.Options,
	phases phaseLog,
	logger *slog.Logger,
) (layer, *journalUnit) {
	writer := &journalUnit{
		source:  source,
		mode:    mode,
		options: *options,
		phases:  phases,
		logger:  logger,
	}
	return layer{
		name:          layerJournal,
		unit:          writer,
		stopBudget:    options.PublishTimeout + exitGrace,
		contributions: journalContributions(),
		ready:         writer.ready,
	}, writer
}

func journalContributions() []contribution {
	return []contribution{
		{
			name:  "records before pubAck",
			bytes: otlp.RequestSlots * record.MaxRecordBytes,
		},
		{
			name:  "publish buffer",
			bytes: natsjs.MaxMessageBytes,
		},
	}
}

func (u *journalUnit) start(ctx context.Context, _ unitSupervisor) error {
	conn := u.source.conns()
	if err := u.awaitStreams(ctx, conn); err != nil {
		return &stageError{
			stage: stageAwaitStreams,
			err:   err,
		}
	}
	opened, err := u.open(conn)
	if err != nil {
		return &stageError{
			stage: stageJournalOpen,
			err:   err,
		}
	}
	u.publish.Store(conn.Publish)
	u.journal = opened
	return nil
}

func (u *journalUnit) open(conn *natsjs.Conn) (*journal.Journal, error) {
	publisher, err := conn.Publisher(u.options.Topology)
	if err != nil {
		return nil, err
	}
	return journal.New(publisher, &u.options)
}

func (u *journalUnit) stop(ctx context.Context) error {
	if u.journal == nil {
		return nil
	}
	return u.journal.Close(ctx)
}

func (u *journalUnit) ready() bool {
	link := u.publish.Load()
	return link != nil && link.Connected()
}

func (u *journalUnit) opened() *journal.Journal {
	return u.journal
}

func (u *journalUnit) awaitStreams(ctx context.Context, conn *natsjs.Conn) error {
	wait := newStreamWait(hintFor(u.mode))
	waits := streamWaits(u.phases, u.logger, u.options.Clock)
	return awaitVerified(ctx, waits, wait, func(ctx context.Context) (natsjs.Verification, error) {
		return verifyWithin(ctx, conn, u.options.Topology, u.mode)
	})
}

func awaitVerified(
	ctx context.Context,
	waits waitLog,
	wait *streamWait,
	verify func(ctx context.Context) (natsjs.Verification, error),
) error {
	for {
		verified, err := verify(ctx)
		if err == nil {
			warnDrifts(ctx, waits.logger, eventStreamNotes, verified.Notes)
			return nil
		}
		if err := waited(ctx, waits, wait, verified, err); err != nil {
			return err
		}
	}
}

func waited(ctx context.Context, waits waitLog, wait *streamWait, verified natsjs.Verification, err error) error {
	reason, waiting := streamWaitOf(verified, err)
	if !waiting {
		return err
	}
	waits.keep(ctx, wait, reason, err)
	return pause(ctx, verifyPause)
}

func verifyWithin(
	ctx context.Context,
	conn *natsjs.Conn,
	topology natsjs.Topology,
	mode natsjs.VerifyMode,
) (natsjs.Verification, error) {
	verifyCtx, cancel := context.WithTimeout(ctx, verifyBudget)
	defer cancel()
	return conn.VerifyTopology(verifyCtx, topology, mode)
}

func streamWaits(phases phaseLog, logger *slog.Logger, clock wallClock) waitLog {
	return waitLog{
		state:  stateWaitingStreams,
		prefix: eventWaitPrefix,
		phases: phases,
		logger: logger,
		clock:  clock,
	}
}

func hintFor(mode natsjs.VerifyMode) waitHint {
	if mode == natsjs.VerifyProvisioned {
		return provisionHint
	}
	return noHint
}

func warnDrifts(ctx context.Context, logger *slog.Logger, event string, drifts []natsjs.Drift) {
	for _, drift := range drifts {
		logger.LogAttrs(ctx, slog.LevelWarn, event, driftFields(drift)...)
	}
}

func driftFields(drift natsjs.Drift) []slog.Attr {
	fields := []slog.Attr{
		slog.String("diff", drift.String()),
		slog.String("bucket", drift.Stream),
		slog.String("want", drift.Want),
		slog.String(drift.Field, drift.Got),
	}
	if drift.Ratio > 0 {
		return append(fields, slog.Float64("ratio", drift.Ratio))
	}
	return fields
}

func streamWaitOf(verified natsjs.Verification, err error) (string, bool) {
	if errors.Is(err, natsjs.ErrStreamDrift) && verified.RepairedByEnsure() {
		return reasonStreamsNotReady, true
	}
	if notProvisioned(err) {
		return reasonStreamsNotReady, true
	}
	if natsjs.Temporary(err) {
		return reasonJetStreamUnavailable, true
	}
	return "", false
}

func notProvisioned(err error) bool {
	return errors.Is(err, checkpoint.ErrNotProvisioned) ||
		errors.Is(err, lease.ErrNotProvisioned)
}
