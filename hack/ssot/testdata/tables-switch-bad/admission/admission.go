package admission

type Reason int

const (
	ReasonShare Reason = iota
	ReasonSlots
	ReasonRate
)

const (
	shareName = "share"
	slotsName = "slots"
	rateName  = "rate"
)

func (r Reason) String() string {
	switch r {
	case ReasonShare:
		return shareName
	case ReasonSlots:
		return slotsName
	case ReasonRate:
		return rateName
	}
	return ""
}

func reasonWeights() map[Reason]int {
	return map[Reason]int{
		ReasonShare: 1,
		ReasonSlots: 2,
		ReasonRate:  3,
	}
}
