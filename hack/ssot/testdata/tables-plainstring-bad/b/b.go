package b

import (
	"slices"

	"example.com/p/a"
)

func Writes(role string) bool {
	return slices.Contains([]string{a.Publish, a.Feed}, role)
}
