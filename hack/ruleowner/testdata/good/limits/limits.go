package limits

import "errors"

var ErrNegative = errors.New("negative limit")

type Options struct {
	Max int
}

type Limiter struct {
	Max int
}

func (o Options) Validate() error {
	if o.Max < 0 {
		return ErrNegative
	}
	return nil
}

func New(options Options) (Limiter, error) {
	if err := options.Validate(); err != nil {
		return Limiter{}, err
	}
	return Limiter{Max: options.Max}, nil
}
