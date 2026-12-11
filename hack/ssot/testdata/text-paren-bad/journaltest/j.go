package journaltest

import "fmt"

func Check(limit int) error {
	return fmt.Errorf("limit %d (receive limit must be positive)", limit)
}
