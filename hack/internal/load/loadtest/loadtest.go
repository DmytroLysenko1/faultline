package loadtest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

func Fixture(t *testing.T, files ...string) load.Package {
	t.Helper()
	loaded, err := load.Loose(t.Context(), ".", files)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	return loaded[0]
}
