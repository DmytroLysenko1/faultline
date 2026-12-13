package broken

import "testing"

func TestKinds(t *testing.T) {
	if Kinds()[true] != 1 {
		t.Fatal("kinds")
	}
}
