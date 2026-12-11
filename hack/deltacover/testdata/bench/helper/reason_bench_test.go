package admission_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

var reasons = [...]admission.Reason{admission.ReasonShare, admission.ReasonSlots, admission.ReasonRate, admission.ReasonCount}
var sentinels = [...]error{admission.ErrShareExceeded, admission.ErrSlotsFull, admission.ErrRateExceeded, admission.ErrUnknownReason}

func all(b *testing.B) {
	for index, reason := range reasons {
		if reason.String() == "" || !errors.Is(admission.RejectionError{Reason: reason}, sentinels[index]) {
			b.Fatalf("reason %d", index)
		}
	}
}

func namesOnly(b *testing.B) {
	for index, reason := range reasons {
		if reason.String() == "" {
			b.Fatalf("reason %d", index)
		}
	}
}

func measured(b *testing.B) {
	all(b)
}

func BenchmarkReasonName(b *testing.B) {
	for b.Loop() {
		measured(b)
	}
}
