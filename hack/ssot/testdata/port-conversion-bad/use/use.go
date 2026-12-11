package use

import (
	"context"

	"example.com/faultline/ingest"
)

type file struct{}

func (file) Append(_ context.Context, _ []byte) error {
	return nil
}

func Opened() any {
	return ingest.SpanJournal(file{})
}
