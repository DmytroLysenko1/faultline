package use

import (
	"context"
	"errors"

	"example.com/faultline/ingest"
)

type Fanout struct {
	Journals []ingest.SpanJournal
}

func (f Fanout) Append(ctx context.Context, body []byte) error {
	var failures []error
	for _, journal := range f.Journals {
		failures = append(failures, journal.Append(ctx, body))
	}
	return errors.Join(failures...)
}
