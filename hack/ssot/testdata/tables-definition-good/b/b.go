package b

import "example.com/g/a"

type class uint8

const (
	classOther class = iota
	classTimeout
	classSealed
	classTooLarge
)

func classOf(reason a.Reason) class {
	switch reason {
	case a.ReasonTimeout:
		return classTimeout
	case a.ReasonSealed:
		return classSealed
	case a.ReasonTooLarge:
		return classTooLarge
	}
	return classOther
}
