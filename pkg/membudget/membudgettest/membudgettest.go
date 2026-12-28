package membudgettest

import (
	"os"

	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

func NoCgroup() ([]byte, error) {
	return nil, os.ErrNotExist
}

func CgroupFile(content string) func() ([]byte, error) {
	return func() ([]byte, error) {
		return []byte(content), nil
	}
}

func BytesByPart(parts []membudget.Contribution) map[string]int64 {
	sizes := make(map[string]int64, len(parts))
	for _, part := range parts {
		sizes[part.Name] = part.Bytes
	}
	return sizes
}
