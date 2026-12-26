package spanmap_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

func newAcceptBatch(tb testing.TB) *ingest.AcceptBatch {
	tb.Helper()
	return otlptest.AcceptBatch(tb, otlptest.DiscardJournal{}, nil)
}
