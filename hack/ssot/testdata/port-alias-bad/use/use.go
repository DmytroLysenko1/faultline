package use

import "example.com/faultline/ingest"

type spanJournal = ingest.SpanJournal

type Unit struct {
	journal spanJournal
}

func (u *Unit) Held() bool {
	return u.journal != nil
}
