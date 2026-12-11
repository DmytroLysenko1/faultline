package use

import "example.com/faultline/ingest"

type SpanJournal = ingest.SpanJournal

type Unit struct {
	journal SpanJournal
}

func (u *Unit) Held() bool {
	return u.journal != nil
}
