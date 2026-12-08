package natsjournaltest

import (
	"context"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

type publisher interface {
	Publish(ctx context.Context, partition uint16, data []byte, msgID string) (bool, error)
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
