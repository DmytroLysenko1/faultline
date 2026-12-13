package recovery

import (
	"fmt"
	"runtime/debug"
)

type PanicError struct {
	Type  string
	Stack []byte
}

func (p *PanicError) Error() string {
	return "recovered a panic of type " + p.Type
}

func Catch(err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}
	*err = &PanicError{
		Type:  fmt.Sprintf("%T", recovered),
		Stack: debug.Stack(),
	}
}
