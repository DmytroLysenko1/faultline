package policy

import (
	"slices"

	"tablesfunc/kind"
)

func Retryable(given kind.Kind) bool {
	return slices.Contains([]kind.Kind{kind.Slot, kind.Wheel}, given)
}
