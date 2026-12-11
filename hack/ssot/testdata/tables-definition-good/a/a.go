package a

type Reason uint8

const (
	ReasonUnexpected Reason = iota
	ReasonTimeout
	ReasonSealed
	ReasonTooLarge
	reasonCount
)

func names() [reasonCount]string {
	return [reasonCount]string{
		ReasonUnexpected: "unexpected",
		ReasonTimeout:    "timeout",
		ReasonSealed:     "sealed",
		ReasonTooLarge:   "too_large",
	}
}

func (r Reason) String() string {
	if r >= reasonCount {
		return names()[ReasonUnexpected]
	}
	return names()[r]
}
