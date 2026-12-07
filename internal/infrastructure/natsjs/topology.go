package natsjs

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var (
	ErrInvalidTopology    = errors.New("invalid journal topology")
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

	ServedPartitions = 1

	FieldPartitions fielderr.Name = "natsjs.Partitions"
	FieldReplicas   fielderr.Name = "natsjs.Replicas"

	StreamConfigVersion = 1

	streamFormat  = "SPANS_P%d"
	subjectFormat = "spans.p%d"

	DeadLetterStream        = "DLQ"
	deadLetterSubjects      = "dlq.>"
	deadLetterFormat        = "dlq.p%d"
	deadLetterMaxAge        = 7 * 24 * time.Hour
	DeadLetterMaxBytes      = 1 << 30
	deadLetterMinDuplicates = 5 * time.Minute

	metaVersion    = "config_version"
	metaPartitions = "partitions"
)

type Compression uint8

const (
	CompressionNone Compression = iota
	CompressionS2
)

var compressions = map[Compression]jetstream.StoreCompression{
	CompressionNone: jetstream.NoCompression,
	CompressionS2:   jetstream.S2Compression,
}

type Topology struct {
	Partitions           int
	Replicas             int
	MaxBytesPerPartition int64
	DuplicateWindow      time.Duration
	Compression          Compression
	ConfigVersion        int
}

func (t Topology) Validate() error {
	for _, check := range []func() error{t.checkPartitions, t.checkReplicas, t.checkLimits, t.checkCompression} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

func (t Topology) ValidateServed() error {
	if err := t.Validate(); err != nil {
		return err
	}
	if t.Partitions != ServedPartitions {
		return &fielderr.Error{
			Field: FieldPartitions,
			Err: fmt.Errorf(
				"%w: %d partitions, want %d until the processor serves more",
				ErrInvalidTopology,
				t.Partitions,
				ServedPartitions,
			),
		}
	}
	return nil
}

func (t Topology) checkPartitions() error {
	if t.Partitions < 1 || t.Partitions > MaxPartitions {
		return &fielderr.Error{
			Field: FieldPartitions,
			Err:   fmt.Errorf("%w: %d partitions, want 1..%d", ErrInvalidTopology, t.Partitions, MaxPartitions),
		}
	}
	return nil
}

func (t Topology) checkReplicas() error {
	return ValidateReplicas(t.Replicas)
}

func ValidateReplicas(replicas int) error {
	if replicas < 1 || replicas > maxReplicas || replicas%2 == 0 {
		return &fielderr.Error{
			Field: FieldReplicas,
			Err:   fmt.Errorf("%w: %d replicas, want 1, 3 or 5", ErrInvalidTopology, replicas),
		}
	}
	return nil
}

func (t Topology) checkLimits() error {
	if t.MaxBytesPerPartition < MaxMessageBytes || t.DuplicateWindow <= 0 || t.ConfigVersion < 1 {
		return fmt.Errorf("%w: max bytes %d (at least %d), duplicate window %s and config version %d must be positive",
			ErrInvalidTopology, t.MaxBytesPerPartition, MaxMessageBytes, t.DuplicateWindow, t.ConfigVersion)
	}
	return nil
}

func (t Topology) checkCompression() error {
	if _, known := compressions[t.Compression]; !known {
		return fmt.Errorf("%w: compression %d", ErrInvalidTopology, t.Compression)
	}
	return nil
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

func (t Topology) configs() []jetstream.StreamConfig {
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
		Compression: compressions[t.Compression],
		Metadata: map[string]string{
			metaVersion:    strconv.Itoa(t.ConfigVersion),
			metaPartitions: strconv.Itoa(t.Partitions),
		},
	}
}
