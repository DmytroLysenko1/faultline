package a

import (
	"fmt"
	"os"
)

func Read(path string) ([]byte, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		cause := err
		return nil, fmt.Errorf("read %s: %w", path, cause)
	}
	return body, nil
}
