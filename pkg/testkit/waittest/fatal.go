package waittest

import (
	"fmt"
	"runtime"
	"testing"
)

type FatalRecorder struct {
	testing.TB
	Failure string
}

func (f *FatalRecorder) Helper() {}

func (f *FatalRecorder) Fatalf(format string, args ...any) {
	f.Failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func (f *FatalRecorder) Stopped(call func()) bool {
	returned := false
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		call()
		returned = true
	}()
	<-finished
	return !returned
}
