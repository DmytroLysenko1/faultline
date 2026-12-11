package self

import "testing"

func TestNegative(t *testing.T) {
	if !Negative(-1) {
		t.Fatal("-1 is negative")
	}
}
