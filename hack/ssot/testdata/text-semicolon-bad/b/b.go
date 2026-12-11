package b

import "fmt"

func Check(limit int) error {
	if limit < 1 {
		return fmt.Errorf("the receive limit must be positive; got %d", limit)
	}
	return nil
}
