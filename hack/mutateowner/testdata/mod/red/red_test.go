package red

import "testing"

func TestZero(t *testing.T) {
	if Zero(0) {
		t.Fatal("red on a clean tree")
	}
}
