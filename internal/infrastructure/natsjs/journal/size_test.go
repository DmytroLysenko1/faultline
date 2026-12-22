package journal_test

import (
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
)

const (
	headerStatusLine    = "NATS/1.0" + natsjstest.CRLF
	headerSeparator     = ": "
	widestStream        = "SPANS_P65535"
	widestTenant        = "tenant-with-a-long-name"
	minSpanWireBytes    = 24
	encodedAtUnixSecond = 1_700_000_000
)

type encoded struct {
	bytes int
	msgID string
	err   error
}

func TestTheLargestRecordWithItsHeadersFitsTheJournalMessage(t *testing.T) {
	spans := spansAcross(record.MaxRecordBytes/minSpanWireBytes, 0)
	tooLarge := sort.Search(len(spans), func(count int) bool {
		return encode(spans[:count+1]).err != nil
	}) + 1
	largest := encode(spans[:tooLarge-1])
	over := encode(spans[:tooLarge])

	if largest.err != nil || !errors.Is(over.err, record.ErrTooLarge) {
		t.Fatalf("encode %d spans = %v, %d spans = %v; want the first accepted and the second ErrTooLarge",
			tooLarge-1, largest.err, tooLarge, over.err)
	}
	message := int64(largest.bytes + headerBytes(largest.msgID))
	if message > natsjs.PayloadNeed() {
		t.Errorf("largest record with headers = %d B, want at most %d B", message, natsjs.PayloadNeed())
	}
}

func encode(spans []span.Span) encoded {
	var made encoded
	made.err = new(record.Encoder).Encode(widestTenant, 0, spans, time.Unix(encodedAtUnixSecond, 0), 0,
		func(data []byte, msgID string) error {
			made.bytes = len(data)
			made.msgID = msgID
			return nil
		})
	return made
}

func headerBytes(msgID string) int {
	return len(headerStatusLine) +
		len(jetstream.MsgIDHeader) + len(headerSeparator) + len(msgID) + len(natsjstest.CRLF) +
		len(jetstream.ExpectedStreamHeader) + len(headerSeparator) + len(widestStream) + len(natsjstest.CRLF) +
		len(natsjstest.CRLF)
}

func TestAJournalMessageCarriesTheLargestRecordAndTheHeaderBudget(t *testing.T) {
	if got := natsjs.PayloadNeed(); got != 6_295_552 {
		t.Errorf("journal message bytes = %d, want 6,295,552", got)
	}
}
