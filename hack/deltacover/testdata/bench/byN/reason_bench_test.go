package admission_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

var reasons = [...]admission.Reason{admission.ReasonShare, admission.ReasonSlots, admission.ReasonRate, admission.ReasonCount}

func BenchmarkReasonName(b *testing.B) {
	matched := make([]bool, 0, b.N)
	for range b.N {
		found := true
		for _, reason := range reasons {
			found = found && reason.String() != "" && errors.Is(admission.RejectionError{Reason: reason}, admission.ErrUnknownReason) == (reason == admission.ReasonCount)
		}
		matched = append(matched, found)
	}
	b.ResetTimer()
	for index := range b.N {
		if !matched[index] {
			b.Fatal("lost")
		}
	}
}
