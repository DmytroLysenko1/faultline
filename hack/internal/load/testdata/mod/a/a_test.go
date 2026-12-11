package a

import "testing"

func TestUp(t *testing.T) {
	if Up("a") != "A" {
		t.Fatal("up")
	}
}
