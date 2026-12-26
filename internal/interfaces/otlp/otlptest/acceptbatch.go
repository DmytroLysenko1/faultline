package otlptest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
)

func AcceptBatch(tb testing.TB, journal ingest.SpanJournal, rules *operation.Rules) *ingest.AcceptBatch {
	tb.Helper()
	accept, err := ingest.NewAcceptBatch(journal, operation.NewNormalizer(rules))
	if err != nil {
		tb.Fatalf("NewAcceptBatch: %v", err)
	}
	return accept
}
