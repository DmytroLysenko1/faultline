package p_test

import (
	"testing"

	"example.com/fixture/p"
)

type timed struct {
	*testing.B
}

func BenchmarkName(b *testing.B) {
	wrapped := timed{B: b}
	for range wrapped.N {
		_ = p.Name(0)
	}
}
