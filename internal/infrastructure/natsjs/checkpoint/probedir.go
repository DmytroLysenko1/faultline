package checkpoint

import (
	"errors"
	"fmt"
	"os"
)

const probePattern = ".writable-*" + spoolSuffix

func ProbeDir(dir string) error {
	probe, err := os.CreateTemp(dir, probePattern)
	if err != nil {
		return fmt.Errorf("probe write: %w", err)
	}
	return errors.Join(probe.Close(), os.Remove(probe.Name()))
}
