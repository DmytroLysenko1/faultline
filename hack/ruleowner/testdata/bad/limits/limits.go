package limits

import "errors"

var ErrNegative = errors.New("negative limit")

type Options struct {
	Max int
}

func (o Options) Validate() error {
	if o.Max < 0 {
		return ErrNegative
	}
	return nil
}
