package rolestack

import "errors"

var ErrConfig = errors.New("invalid config")

type configError struct {
	Err error
}

func (c *configError) Error() string {
	return c.Err.Error()
}

func (c *configError) Unwrap() []error {
	return []error{
		c.Err,
		ErrConfig,
	}
}

func ConfigRefusal(err error) error {
	return &configError{
		Err: err,
	}
}

func RefusalCode(err error) ExitCode {
	if errors.Is(err, ErrConfig) {
		return ExitConfig
	}
	return ExitFailure
}
