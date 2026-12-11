package b

import "fmt"

func Check(limit int) error {
	if limit < 1 {
		return fmt.Errorf("config - the receive limit must be positive (%d)", limit)
	}
	return nil
}
