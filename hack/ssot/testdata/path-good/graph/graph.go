package graph

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var ErrTooLarge = errors.New("graph file too large")

const maxBytes = 1 << 20

func readFile(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("open graph: %w", err)
	}
	defer root.Close()
	body, err := root.ReadFile(filepath.Base(path))
	if err != nil {
		return nil, fmt.Errorf("read graph: %w", err)
	}
	if len(body) > maxBytes {
		return nil, fmt.Errorf("graph %s: %w", path, ErrTooLarge)
	}
	return body, nil
}
