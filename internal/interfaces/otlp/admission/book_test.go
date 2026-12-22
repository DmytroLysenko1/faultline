package admission_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

func TestTheBookIsPrunedWithinTheActiveWindow(t *testing.T) {
	if admission.PruneInterval >= otlp.ActiveTokenWindow {
		t.Errorf("prune interval %s, want shorter than the active window %s", admission.PruneInterval, otlp.ActiveTokenWindow)
	}
}
