package recovery

import (
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
)

type PanicError struct {
	Type  string
	Stack []byte
}

func (p *PanicError) Error() string {
	return "recovered a panic of type " + p.Type
}

func Recovered(recovered any) *PanicError {
	return &PanicError{
		Type:  fmt.Sprintf("%T", recovered),
		Stack: debug.Stack(),
	}
}

func IsAbort(recovered any) bool {
	err, isError := recovered.(error)
	return isError && errors.Is(err, http.ErrAbortHandler)
}

func Catch(err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}
	*err = Recovered(recovered)
}
