package natsjs

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

var (
	ErrInvalidTopology    = errors.New("invalid journal topology")
	errPartitionCount     = errors.New("partitions, want")
	errReplicaCount       = errors.New("replicas, want")
	ErrUnknownCompression = errors.New("is not a known compression")
	ErrStreamDrift        = errors.New("journal stream configuration drifted")
	ErrPayloadLimit       = errors.New("nats max_payload is below the journal record limit")
	ErrUnknownPartition   = errors.New("partition outside the journal topology")
	ErrDeadLetterTopology = errors.New("dead letter stream not ready")
)

const (
	HeaderBudget    = 4 << 10
	MaxMessageBytes = 8 << 20
	MaxPartitions   = 256
	maxReplicas     = 5

	ServedPartitions         = 1
	MinServedMaxBytes        = size.GiB
	MaxServedMaxBytes        = 256 * size.GiB
	MinServedDuplicateWindow = 5 * time.Minute
	MaxServedDuplicateWindow = 15 * time.Minute

	FieldPartitions      fielderr.Name = "natsjs.Partitions"
	FieldReplicas        fielderr.Name = "natsjs.Replicas"
	FieldStreamSize      fielderr.Name = "natsjs.MaxBytesPerPartition"
	FieldDuplicateWindow fielderr.Name = "natsjs.DuplicateWindow"
	FieldConfigVersion   fielderr.Name = "natsjs.ConfigVersion"
	FieldCompression     fielderr.Name = "natsjs.Compression"

	StreamConfigVersion = 1

	streamFormat  = "SPANS_P%d"
	subjectFormat = "spans.p%d"

	DeadLetterStream        = "DLQ"
	deadLetterSubjects      = "dlq.>"
	deadLetterFormat        = "dlq.p%d"
	deadLetterMaxAge        = 7 * 24 * time.Hour
	DeadLetterMaxBytes      = 1 << 30
	deadLetterMinDuplicates = 5 * time.Minute

	KVStreamPrefix = "KV_"

	metaVersion    = "config_version"
	metaPartitions = "partitions"

	choiceBreak = " or "

	partitionPrefix = "p"
	decimalBase     = 10
)

type Compression uint8

const (
	CompressionNone Compression = iota
	CompressionS2
	compressionKinds
)

type compressionChoice struct {
	Name  string
	Store jetstream.StoreCompression
}

func compressionChoices() [compressionKinds]compressionChoice {
	return [compressionKinds]compressionChoice{
		CompressionNone: {
			Name:  "none",
			Store: jetstream.NoCompression,
		},
		CompressionS2: {
			Name:  "s2",
			Store: jetstream.S2Compression,
		},
	}
}

func ParseCompression(raw string) (Compression, error) {
	choices := compressionChoices()
	names := make([]string, 0, len(choices))
	for kind, choice := range choices {
		if choice.Name == raw {
			return Compression(kind), nil
		}
		names = append(names, choice.Name)
	}
	wanted := strings.Join(names, choiceBreak)
	return CompressionNone, fielderr.Refused(fmt.Errorf("%q %w, want %s", raw, ErrUnknownCompression, wanted))
}

func (c Compression) store() jetstream.StoreCompression {
	return compressionChoices()[c].Store
}

type Topology struct {
	Partitions           int
	Replicas             int
	MaxBytesPerPartition int64
	DuplicateWindow      time.Duration
	Compression          Compression
	ConfigVersion        int
}

type topologyBounds struct {
	partitions      func(partitions int) error
	maxBytes        fielderr.Limit[int64]
	duplicateWindow fielderr.Limit[time.Duration]
}

func (t Topology) Validate() error {
	return t.validate(structuralBounds())
}

func (t Topology) ValidateServed() error {
	return t.validate(servedBounds())
}

func (t Topology) validate(bounds *topologyBounds) error {
	return errors.Join(
		bounds.partitions(t.Partitions),
		ValidateReplicas(t.Replicas),
		bounds.maxBytes.Check(t.MaxBytesPerPartition),
		bounds.duplicateWindow.Check(t.DuplicateWindow),
		t.checkVersion(),
		t.checkCompression(),
	)
}

func structuralBounds() *topologyBounds {
	return &topologyBounds{
		partitions:      checkPartitions,
		maxBytes:        streamSize().AtLeast(MaxMessageBytes),
		duplicateWindow: duplicateWindow().AtLeast(time.Nanosecond),
	}
}

func servedBounds() *topologyBounds {
	return &topologyBounds{
		partitions:      checkServedPartitions,
		maxBytes:        streamSize().Between(MinServedMaxBytes, MaxServedMaxBytes),
		duplicateWindow: duplicateWindow().Between(MinServedDuplicateWindow, MaxServedDuplicateWindow),
	}
}

func checkServedPartitions(partitions int) error {
	if partitions != ServedPartitions {
		return &fielderr.Error{
			Field: FieldPartitions,
			Err:   fmt.Errorf("%d %w %d until the processor serves more", partitions, errPartitionCount, ServedPartitions),
			Kind:  ErrInvalidTopology,
		}
	}
	return nil
}

func checkPartitions(partitions int) error {
	if partitions < 1 || partitions > MaxPartitions {
		return &fielderr.Error{
			Field: FieldPartitions,
			Err:   fmt.Errorf("%d %w 1..%d", partitions, errPartitionCount, MaxPartitions),
			Kind:  ErrInvalidTopology,
		}
	}
	return nil
}

func ValidateReplicas(replicas int) error {
	if replicas < 1 || replicas > maxReplicas || replicas%2 == 0 {
		return &fielderr.Error{
			Field: FieldReplicas,
			Err:   fmt.Errorf("%d %w 1, 3 or 5", replicas, errReplicaCount),
			Kind:  ErrInvalidTopology,
		}
	}
	return nil
}

func (t Topology) checkVersion() error {
	if t.ConfigVersion < 1 {
		return &fielderr.Error{
			Field: FieldConfigVersion,
			Err:   fmt.Errorf("%d %w", t.ConfigVersion, fielderr.ErrNotPositive),
			Kind:  ErrInvalidTopology,
		}
	}
	return nil
}

func (t Topology) checkCompression() error {
	if t.Compression >= compressionKinds {
		return &fielderr.Error{
			Field: FieldCompression,
			Err:   fmt.Errorf("%d %w", t.Compression, ErrUnknownCompression),
			Kind:  ErrInvalidTopology,
		}
	}
	return nil
}

func streamSize() fielderr.Limit[int64] {
	return fielderr.Sizes(FieldStreamSize).Within(ErrInvalidTopology)
}

func duplicateWindow() fielderr.Limit[time.Duration] {
	return fielderr.Durations(FieldDuplicateWindow).Within(ErrInvalidTopology)
}

func PartitionLabel(partition uint16) string {
	return partitionPrefix + strconv.FormatUint(uint64(partition), decimalBase)
}

func (t Topology) Stream(partition uint16) string {
	return fmt.Sprintf(streamFormat, partition)
}

func (t Topology) Subject(partition uint16) string {
	return fmt.Sprintf(subjectFormat, partition)
}

func (t Topology) DeadLetterSubject(partition uint16) string {
	return fmt.Sprintf(deadLetterFormat, partition)
}

func (t Topology) deadLetterConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        DeadLetterStream,
		Subjects:    []string{deadLetterSubjects},
		Retention:   jetstream.LimitsPolicy,
		Discard:     jetstream.DiscardNew,
		Storage:     jetstream.FileStorage,
		Replicas:    t.Replicas,
		MaxAge:      deadLetterMaxAge,
		MaxMsgSize:  payloadNeedBytes,
		MaxBytes:    DeadLetterMaxBytes,
		Duplicates:  max(t.DuplicateWindow, deadLetterMinDuplicates),
		Compression: jetstream.NoCompression,
		AllowDirect: false,
		Metadata: map[string]string{
			metaVersion: strconv.Itoa(t.ConfigVersion),
		},
	}
}

func (t Topology) StreamConfigs() []jetstream.StreamConfig {
	configs := make([]jetstream.StreamConfig, 0, t.Partitions+1)
	for partition := range t.Partitions {
		configs = append(configs, t.config(uint16(partition)))
	}
	return append(configs, t.deadLetterConfig())
}

func (t Topology) config(partition uint16) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        t.Stream(partition),
		Subjects:    []string{t.Subject(partition)},
		Retention:   jetstream.LimitsPolicy,
		Discard:     jetstream.DiscardNew,
		Storage:     jetstream.FileStorage,
		Replicas:    t.Replicas,
		MaxAge:      0,
		MaxMsgSize:  MaxMessageBytes,
		MaxBytes:    t.MaxBytesPerPartition,
		Duplicates:  t.DuplicateWindow,
		Compression: t.Compression.store(),
		Metadata: map[string]string{
			metaVersion:    strconv.Itoa(t.ConfigVersion),
			metaPartitions: strconv.Itoa(t.Partitions),
		},
	}
}
