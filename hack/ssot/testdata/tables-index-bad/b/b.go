package b

import (
	"slices"

	"example.com/i/a"
)

func Rank(level a.Level) int {
	return slices.Index([]a.Level{a.LevelLow, a.LevelMid, a.LevelHigh}, level)
}

func Escalates(level a.Level) bool {
	return slices.Index([]a.Level{a.LevelMid, a.LevelHigh}, level) >= 0
}
