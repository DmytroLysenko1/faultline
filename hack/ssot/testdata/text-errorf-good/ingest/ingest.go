package ingest

import "fmt"

func Wrap(path string, cause error) error {
	return fmt.Errorf("read %s: %w", path, cause)
}

func Usage() string {
	return "span journal is unavailable now"
}
