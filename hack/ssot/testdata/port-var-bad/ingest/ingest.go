package ingest

import "context"

type SpanJournal interface {
	Append(ctx context.Context, body []byte) error
}

type Usecase struct {
	journal SpanJournal
}

func New(journal SpanJournal) *Usecase {
	return &Usecase{journal: journal}
}

func (u *Usecase) Accept(ctx context.Context, body []byte) error {
	return u.journal.Append(ctx, body)
}
