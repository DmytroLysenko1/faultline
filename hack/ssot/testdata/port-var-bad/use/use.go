package use

import (
	"context"

	"example.com/faultline/ingest"
)

func Append(ctx context.Context, value any, body []byte) error {
	var journal ingest.SpanJournal
	journal, _ = value.(interface {
		Append(ctx context.Context, body []byte) error
	})
	return journal.Append(ctx, body)
}
