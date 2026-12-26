package natsjournaltest

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

type publisher interface {
	Publish(ctx context.Context, partition uint16, data []byte, msgID string) (bool, error)
}

type Call struct {
	Partition uint16
	MsgID     string
	Data      []byte
	Deadline  time.Time
}

type Publisher struct {
	Answer func(ctx context.Context, partition uint16) (bool, error)

	lock  sync.Mutex
	calls []Call
}

func (p *Publisher) Publish(ctx context.Context, partition uint16, data []byte, msgID string) (bool, error) {
	p.note(ctx, partition, data, msgID)
	return p.Answer(ctx, partition)
}

func (p *Publisher) note(ctx context.Context, partition uint16, data []byte, msgID string) {
	deadline, _ := ctx.Deadline()
	p.lock.Lock()
	defer p.lock.Unlock()
	p.calls = append(p.calls, Call{
		Partition: partition,
		MsgID:     msgID,
		Data:      slices.Clone(data),
		Deadline:  deadline,
	})
}

func (p *Publisher) Calls() []Call {
	p.lock.Lock()
	defer p.lock.Unlock()
	return slices.Clone(p.calls)
}

func Open(tb testing.TB, written publisher, options *journal.Options) *journal.Journal {
	tb.Helper()
	prepared, err := journal.Prepare(options)
	if err != nil {
		tb.Fatalf("prepare journal: %v", err)
	}
	opened, err := prepared.Open(written)
	if err != nil {
		tb.Fatalf("open journal: %v", err)
	}
	return opened
}
