package b

import "fmt"

func Check(n int) error {
	return fmt.Errorf("bad size, want 1, got %d", n)
}
