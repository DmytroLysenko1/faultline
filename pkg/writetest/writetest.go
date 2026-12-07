package writetest

import "io"

type failing struct {
	err error
}

func (f failing) Write([]byte) (int, error) {
	return 0, f.err
}

func Failing(err error) io.Writer {
	return failing{
		err: err,
	}
}
