package membudgettest

import "os"

func NoCgroup() ([]byte, error) {
	return nil, os.ErrNotExist
}

func CgroupFile(content string) func() ([]byte, error) {
	return func() ([]byte, error) {
		return []byte(content), nil
	}
}
