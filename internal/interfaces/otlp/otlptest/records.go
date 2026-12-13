package otlptest

import (
	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

type AcceptedRecord struct {
	Resource resource.Resource
	Record   ingest.Record
}

func RecordsOf(command ingest.AcceptCommand) []AcceptedRecord {
	var records []AcceptedRecord
	for source, record := range command.Records {
		records = append(records, AcceptedRecord{
			Resource: source,
			Record:   *record,
		})
	}
	return records
}
