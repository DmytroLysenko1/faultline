package a

import (
	"testing"

	"example.invalid/vendor/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}
