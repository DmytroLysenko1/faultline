package b

import "fmt"

func Check(limit int) error {
	if limit < 1 {
		return fmt.Errorf("the receive limit %d must be positive", limit)
	}
	return nil
}
