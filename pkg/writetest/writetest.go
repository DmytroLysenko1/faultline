package writetest

import "io"

type failing struct {
	left int
	err  error
}

func (f *failing) Write(p []byte) (int, error) {
	if f.left <= 0 {
		return 0, f.err
	}
	f.left--
	return len(p), nil
}

func Failing(err error) io.Writer {
	return FailingAfter(0, err)
}

func FailingAfter(writes int, err error) io.Writer {
	return &failing{
		left: writes,
		err:  err,
	}
}
