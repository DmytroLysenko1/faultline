package regularfile

import (
	"errors"
	"fmt"
	"os"
)

var ErrNotRegular = errors.New("not a regular file")

func Check(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w (%s)", ErrNotRegular, info.Mode().Type())
	}
	return nil
}
