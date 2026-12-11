package p_test

import (
	"testing"

	"example.com/fixture/p"
)

func BenchmarkName(b *testing.B) {
	b.ResetTimer()
	for range b.N {
		_ = p.Name(0)
	}
}
