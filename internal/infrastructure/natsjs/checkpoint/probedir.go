package checkpoint

import (
	"errors"
	"fmt"
	"os"
)

func ProbeDir(dir string) error {
	probe, err := os.CreateTemp(dir, ".writable-*")
	if err != nil {
		return fmt.Errorf("probe write: %w", err)
	}
	return errors.Join(probe.Close(), os.Remove(probe.Name()))
}
