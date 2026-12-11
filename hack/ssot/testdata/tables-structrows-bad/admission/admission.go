package admission

type Reason int

const (
	ReasonSlots Reason = iota
	ReasonShare
	ReasonRate
)

type row struct {
	Reason Reason
	Name   string
}

func Rows() []row {
	return []row{
		{Reason: ReasonSlots, Name: "slots"},
		{Reason: ReasonShare, Name: "share"},
		{Reason: ReasonRate, Name: "rate"},
	}
}
