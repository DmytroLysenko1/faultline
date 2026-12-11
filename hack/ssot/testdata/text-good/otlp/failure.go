package otlp

import "example.com/faultline/ingest"

const shortCode = "unavailable"

func Message() string {
	return ingest.ErrUnavailable.Error()
}

func Code() string {
	return shortCode
}
