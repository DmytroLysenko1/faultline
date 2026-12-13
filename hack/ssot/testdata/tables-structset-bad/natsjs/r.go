package natsjs

type Reason uint8

const (
	ReasonUnexpected Reason = iota
	ReasonNoResponders
	ReasonTimeout
	ReasonDisconnected
	ReasonSealed
	reasonCount
)

var unanswered = map[Reason]struct{}{
	ReasonNoResponders: {},
	ReasonDisconnected: {},
	ReasonTimeout:      {},
}

func (r Reason) Unanswered() bool {
	_, ok := unanswered[r]
	return ok
}
