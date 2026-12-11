package otlp

import "example.com/faultline/admission"

type label struct {
	Reason admission.Reason
	Text   string
}

func Labels() []label {
	return []label{
		{Reason: admission.ReasonSlots, Text: "slots"},
		{Reason: admission.ReasonShare, Text: "share"},
		{Reason: admission.ReasonRate, Text: "rate"},
	}
}
