package third

import "example.com/faultline/use"

type Holder struct {
	Journal use.SpanJournal
}

func (h Holder) Held() bool {
	return h.Journal != nil
}
