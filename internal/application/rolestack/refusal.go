package rolestack

import (
	"errors"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

type configError struct {
	Err error
}

func (c *configError) Error() string {
	return c.Err.Error()
}

func (c *configError) Unwrap() error {
	return c.Err
}

func (c *configError) Is(target error) bool {
	return target == fielderr.ErrConfig
}

func ConfigRefusal(err error) error {
	if err == nil {
		return nil
	}
	return &configError{
		Err: err,
	}
}

func RefusalCode(err error) ExitCode {
	if errors.Is(err, fielderr.ErrConfig) {
		return ExitConfig
	}
	return ExitFailure
}
