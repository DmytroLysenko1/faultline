package otlp

import "fmt"

func Unavailable(cause error) error {
	return fmt.Errorf("span journal unavailable: %w", cause)
}
