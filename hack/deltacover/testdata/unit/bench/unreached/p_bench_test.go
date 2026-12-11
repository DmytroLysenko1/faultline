package p_test

import (
	"testing"

	"example.com/fixture/p"
)

func BenchmarkName(b *testing.B) {
	for b.Loop() {
		_ = p.Name(0)
	}
}
