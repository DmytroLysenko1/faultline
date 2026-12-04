package natsunit

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	layerJournal     = "journal"
	stageJournalOpen = "journal/open"

	StageAwaitStreams = "journal/await_streams"
)

type JournalConfig struct {
	Options      journal.Options
	RequestSlots int
	Logger       *slog.Logger
}

type Journals struct {
	source  *Conns
	slots   int
	options journal.Options
	phases  rolestack.PhaseLog
	logger  *slog.Logger
	publish atomic.Pointer[natsjs.Link]
	journal *journal.Journal
}

func JournalLayer(conns *Conns, config *JournalConfig, phases rolestack.PhaseLog) (rolestack.Layer, *Journals) {
	writer := &Journals{
		source:  conns,
		slots:   config.RequestSlots,
		options: config.Options,
		phases:  phases,
		logger:  config.Logger,
	}
	return rolestack.Layer{
		Name:          layerJournal,
		Unit:          writer,
		StopBudget:    config.Options.PublishTimeout,
		Contributions: writer.contributions,
		Ready:         writer.ready,
	}, writer
}

func (u *Journals) contributions() []membudget.Contribution {
	return []membudget.Contribution{
		{
			Name:  "records before pubAck",
			Bytes: int64(u.slots) * record.MaxRecordBytes,
		},
	}
}

func (u *Journals) Start(ctx context.Context, _ rolestack.Supervisor) error {
	conn := u.source.Conn()
	if err := u.awaitStreams(ctx, conn); err != nil {
		return &rolestack.StageError{
			Stage: StageAwaitStreams,
			Err:   err,
		}
	}
	opened, err := u.open(conn)
	if err != nil {
		return &rolestack.StageError{
			Stage: stageJournalOpen,
			Err:   err,
		}
	}
	u.publish.Store(conn.Publish)
	u.journal = opened
	return nil
}

func (u *Journals) open(conn *natsjs.Conn) (*journal.Journal, error) {
	publisher, err := conn.Publisher(u.options.Topology)
	if err != nil {
		return nil, err
	}
	return journal.New(publisher, &u.options)
}

func (u *Journals) Stop(ctx context.Context) error {
	if u.journal == nil {
		return nil
	}
	return u.journal.Close(ctx)
}

func (u *Journals) ready() bool {
	link := u.publish.Load()
	return link != nil && link.Connected()
}

func (u *Journals) Opened() *journal.Journal {
	return u.journal
}

func (u *Journals) awaitStreams(ctx context.Context, conn *natsjs.Conn) error {
	wait := rolestack.NewStreamWait(streamwait.Hint)
	waits := streamwait.Waits(u.phases, u.logger, u.options.Clock)
	return streamwait.Await(ctx, waits, wait, func(ctx context.Context) (natsjs.Verification, error) {
		return streamwait.Verify(ctx, conn, u.options.Topology)
	})
}
