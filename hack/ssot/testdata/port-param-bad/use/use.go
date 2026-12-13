package use

import (
	"context"

	"example.com/faultline/ingest"
)

func Append(ctx context.Context, journal ingest.SpanJournal, body []byte) error {
	return journal.Append(ctx, body)
}
