package admission_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

var reasons = [...]admission.Reason{admission.ReasonShare, admission.ReasonSlots, admission.ReasonRate, admission.ReasonCount}

func fixture() []string {
	var labels []string
	for _, reason := range reasons {
		labels = append(labels, reason.String()+": "+admission.RejectionError{Reason: reason}.Error())
	}
	return labels
}

func BenchmarkReasonName(b *testing.B) {
	fixtures := make([][]string, b.N)
	for index := range b.N {
		fixtures[index] = fixture()
	}
	b.ResetTimer()
	total := 0
	for index := range b.N {
		total += len(fixtures[index])
	}
	if total == 0 {
		b.Fatal("no labels")
	}
}
