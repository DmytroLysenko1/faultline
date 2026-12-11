package admission_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
)

var reasons = [...]admission.Reason{admission.ReasonShare, admission.ReasonSlots, admission.ReasonRate, admission.ReasonCount}

func prepared(b *testing.B) []string {
	var labels []string
	for range b.N {
		for _, reason := range reasons {
			labels = append(labels, reason.String()+": "+admission.RejectionError{Reason: reason}.Error())
		}
	}
	return labels
}
