package a

import (
	"errors"
	"fmt"
	"os"
)

var errUnreadable = errors.New("spool file unreadable")

func Read(path string) ([]byte, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, errors.Join(errUnreadable, err))
	}
	return body, nil
}
