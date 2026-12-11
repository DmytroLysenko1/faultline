package user

import (
	"testing"

	"corpus/owner"
)

func TestEven(t *testing.T) {
	if !owner.Even(2) {
		t.Fatal("2 is even")
	}
}
