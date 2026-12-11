package natsjs

type Reason int

const (
	ReasonUnexpected Reason = iota
	ReasonNoResponders
	ReasonTimeout
	ReasonDisconnected
	ReasonInProcess
)

func (r Reason) Retryable() bool {
	return r == ReasonNoResponders || r == ReasonDisconnected || r == ReasonTimeout
}
