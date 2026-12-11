package admission_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

func BenchmarkReasonName(b *testing.B) {
	for b.Loop() {
		if admission.ReasonShare.String() == "" || admission.ReasonCount.String() == "" {
			b.Fatal("reason lost its name")
		}
		if !errors.Is(admission.RejectionError{Reason: admission.ReasonShare}, admission.ErrShareExceeded) || !errors.Is(admission.RejectionError{Reason: admission.ReasonCount}, admission.ErrUnknownReason) {
			b.Fatal("reason lost its sentinel")
		}
	}
}
