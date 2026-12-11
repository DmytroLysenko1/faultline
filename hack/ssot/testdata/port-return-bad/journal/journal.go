package journal

import (
	"context"

	"example.com/faultline/ingest"
)

type Journal struct {
	appended int
}

func (j *Journal) Append(_ context.Context, body []byte) error {
	j.appended += len(body)
	return nil
}

func SpanSource(opened func() *Journal) func() ingest.SpanJournal {
	return func() ingest.SpanJournal {
		return opened()
	}
}
