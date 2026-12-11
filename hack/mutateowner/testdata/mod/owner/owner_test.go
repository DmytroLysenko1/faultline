package owner

import "testing"

func TestPositive(t *testing.T) {
	if !Positive(1) {
		t.Fatal("1 is positive")
	}
}
