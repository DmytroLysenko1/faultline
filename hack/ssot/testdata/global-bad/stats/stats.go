package stats

type uploadClass int

const (
	classOther uploadClass = iota
	classTimeout
)

var uploadClassNames = [...]string{
	classOther:   "other",
	classTimeout: "timeout",
}

func (c uploadClass) String() string {
	return uploadClassNames[c]
}
