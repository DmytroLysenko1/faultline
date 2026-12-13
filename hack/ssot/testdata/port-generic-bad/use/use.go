package use

import (
	"context"

	"example.com/faultline/ingest"
)

type Pool[J ingest.SpanJournal] struct {
	Journals []J
}

func (p Pool[J]) First(ctx context.Context, body []byte) error {
	return p.Journals[0].Append(ctx, body)
}
