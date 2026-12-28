package checkpoint

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
)

const (
	headerPosition          = "Checkpoint-Position"
	headerReceivedAt        = "Checkpoint-Received-At"
	headerStreamCreated     = "Checkpoint-Stream-Created"
	headerEpoch             = "Checkpoint-Epoch"
	headerCheckpointVersion = "Checkpoint-Format-Version"
	headerRecordVersion     = "Checkpoint-Record-Version"
	headerLimitsHash        = "Checkpoint-Limits-Hash"
	headerRulesHash         = "Checkpoint-Rules-Hash"
	headerPartition         = "Checkpoint-Partition"
)

var errBadHeader = errors.New("checkpoint meta header does not parse")

type unsignedInteger interface {
	~uint8 | ~uint16 | ~uint32 | ~uint64
}

func number[T unsignedInteger](name string, at func(*processing.CheckpointMeta) *T) headerField {
	return headerField{
		name: name,
		bits: bits.Len64(uint64(^T(0))),
		load: func(m *processing.CheckpointMeta) uint64 {
			return uint64(*at(m))
		},
		store: func(m *processing.CheckpointMeta, v uint64) {
			*at(m) = T(v)
		},
	}
}

func instant(name string, at func(*processing.CheckpointMeta) *time.Time) headerField {
	return headerField{
		name: name,
		bits: uintBits,
		load: func(m *processing.CheckpointMeta) uint64 {
			return unixNanos(*at(m))
		},
		store: func(m *processing.CheckpointMeta, v uint64) {
			*at(m) = unixTime(v)
		},
	}
}

type headerField struct {
	name  string
	bits  int
	load  func(meta *processing.CheckpointMeta) uint64
	store func(meta *processing.CheckpointMeta, value uint64)
}

var headerFields = []headerField{
	number(headerPartition, func(m *processing.CheckpointMeta) *uint16 {
		return &m.Position.Partition
	}),
	number(headerPosition, func(m *processing.CheckpointMeta) *uint64 {
		return &m.Position.Sequence
	}),
	instant(headerReceivedAt, func(m *processing.CheckpointMeta) *time.Time {
		return &m.ReceivedAt
	}),
	instant(headerStreamCreated, func(m *processing.CheckpointMeta) *time.Time {
		return &m.StreamCreated
	}),
	number(headerEpoch, func(m *processing.CheckpointMeta) *uint64 {
		return &m.Epoch
	}),
	number(headerCheckpointVersion, func(m *processing.CheckpointMeta) *uint32 {
		return &m.CheckpointVersion
	}),
	number(headerRecordVersion, func(m *processing.CheckpointMeta) *uint8 {
		return &m.RecordVersion
	}),
	number(headerLimitsHash, func(m *processing.CheckpointMeta) *uint64 {
		return &m.LimitsHash
	}),
	number(headerRulesHash, func(m *processing.CheckpointMeta) *uint32 {
		return &m.RulesHash
	}),
}

func encodeMeta(meta *processing.CheckpointMeta) nats.Header {
	headers := make(nats.Header, len(headerFields))
	values := make([]string, len(headerFields))
	for index, field := range headerFields {
		values[index] = strconv.FormatUint(field.load(meta), decimal)
		headers[field.name] = values[index : index+1 : index+1]
	}
	if meta.Continuity.Known() {
		headers[headerWindows] = []string{continuityText(&meta.Continuity)}
	}
	return headers
}

func decodeMeta(headers nats.Header) (processing.CheckpointMeta, error) {
	var meta processing.CheckpointMeta
	for _, field := range headerFields {
		value, err := strconv.ParseUint(headers.Get(field.name), decimal, field.bits)
		if err != nil {
			return processing.CheckpointMeta{}, fmt.Errorf("%w: %w: %s: %w", errCorrupt, errBadHeader,
				field.name, err)
		}
		field.store(&meta, value)
	}
	if _, saved := headers[headerWindows]; !saved {
		return meta, nil
	}
	continuity, err := continuityOf(headers.Get(headerWindows))
	if err != nil {
		return processing.CheckpointMeta{}, err
	}
	meta.Continuity = continuity
	return meta, nil
}

func unixNanos(at time.Time) uint64 {
	if at.IsZero() {
		return 0
	}
	return uint64(at.UnixNano())
}

func unixTime(nanos uint64) time.Time {
	if nanos == 0 || nanos > math.MaxInt64 {
		return time.Time{}
	}
	return time.Unix(0, int64(nanos)).UTC()
}
