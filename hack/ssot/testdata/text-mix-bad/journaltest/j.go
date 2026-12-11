package journaltest

import "fmt"

func Check(limit int) error {
	return fmt.Errorf("receive limit must be positive, got %d", limit)
}
