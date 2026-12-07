package regularfile

import (
	"errors"
	"fmt"
	"os"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrNotRegular = errors.New("not a regular file")

func Check(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fielderr.Refused(err)
	}
	if !info.Mode().IsRegular() {
		return fielderr.Refused(fmt.Errorf("%w (%s)", ErrNotRegular, info.Mode().Type()))
	}
	return nil
}
