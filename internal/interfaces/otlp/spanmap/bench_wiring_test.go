package spanmap_test

import (
	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

func newAcceptBatch() *ingest.AcceptBatch {
	return ingest.NewAcceptBatch(otlptest.DiscardJournal{}, operation.NewNormalizer(nil))
}
