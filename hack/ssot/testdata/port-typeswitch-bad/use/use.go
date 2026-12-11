package use

import "example.com/faultline/ingest"

func Journalled(value any) bool {
	switch value.(type) {
	case ingest.SpanJournal:
		return true
	}
	return false
}
