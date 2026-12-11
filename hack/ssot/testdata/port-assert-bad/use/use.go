package use

import "example.com/faultline/ingest"

func Journalled(value any) bool {
	_, ok := value.(ingest.SpanJournal)
	return ok
}
