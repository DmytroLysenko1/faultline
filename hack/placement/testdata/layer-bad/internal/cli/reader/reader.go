package reader

import "os"

func Read(key string) string {
	return os.Getenv(key)
}
