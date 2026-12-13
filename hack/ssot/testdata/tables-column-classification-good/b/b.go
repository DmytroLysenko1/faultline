package b

import "ex/a"

type class int

const (
	classOther class = iota
	classRetry
)

func classes() map[a.Reason]class {
	return map[a.Reason]class{
		a.Timeout: classRetry,
		a.Refused: classRetry,
	}
}

func Classify(reason a.Reason) class {
	return classes()[reason]
}
