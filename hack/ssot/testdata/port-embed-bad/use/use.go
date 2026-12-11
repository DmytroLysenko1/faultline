package use

import (
	"context"

	"example.com/faultline/ingest"
)

type spanJournal interface {
	ingest.SpanJournal
	Flush(ctx context.Context) error
}

type Unit struct {
	journal spanJournal
}

func (u *Unit) Held() bool {
	return u.journal != nil
}
