package rolestack

import (
	"errors"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

func RefusalCode(err error) ExitCode {
	if errors.Is(err, fielderr.ErrConfig) {
		return ExitConfig
	}
	return ExitFailure
}
