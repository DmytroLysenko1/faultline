package p_test

import (
	"testing"

	"example.com/fixture/p"
)

func paused(b *testing.B) string {
	b.StopTimer()
	name := p.Name(0)
	b.StartTimer()
	return name
}
