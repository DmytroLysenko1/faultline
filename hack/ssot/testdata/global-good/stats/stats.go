package stats

import "errors"

type uploadClass int

const (
	classOther uploadClass = iota
	classTimeout
)

var ErrUnknownClass = errors.New("unknown upload class")

var _ = uploadClass.String

func uploadClassNames() [2]string {
	return [...]string{
		classOther:   "other",
		classTimeout: "timeout",
	}
}

func (c uploadClass) String() string {
	return uploadClassNames()[c]
}

func Parse(name string) (uploadClass, error) {
	for class, known := range uploadClassNames() {
		if known == name {
			return uploadClass(class), nil
		}
	}
	return classOther, ErrUnknownClass
}
