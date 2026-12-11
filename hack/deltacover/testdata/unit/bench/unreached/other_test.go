package p_test

import (
	"testing"

	"example.com/fixture/p"
)

func BenchmarkKept(b *testing.B) {
	for range b.N {
		_ = p.Kept()
	}
}
