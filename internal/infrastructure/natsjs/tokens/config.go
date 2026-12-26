package tokens

import (
	"reflect"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	Bucket          = "ingest_tokens"
	MaxGrants       = 1024
	MaxValueBytes   = 1 << 10
	MaxMessageBytes = 2 << 10
	MaxBucketBytes  = 1 << 20
	MinDuplicates   = 2 * time.Minute
	keysPerSubject  = 1
)

const (
	StreamName    = natsjs.KVStreamPrefix + Bucket
	subjectPrefix = "$KV." + Bucket + "."
	allSubjects   = subjectPrefix + ">"
)

type fieldClass uint8

const (
	classBlocksReading fieldClass = iota
	classStrict
	classWarn
	classIrreversible
	classCount
)

type configVerdict struct {
	byClass [classCount][]string
}

func (v *configVerdict) blocksReading() []string {
	return v.byClass[classBlocksReading]
}

func (v *configVerdict) drifted() bool {
	return len(v.byClass[classBlocksReading]) > 0 || len(v.byClass[classStrict]) > 0
}

func (v *configVerdict) irreversible() bool {
	return len(v.byClass[classIrreversible]) > 0
}

func (v *configVerdict) notes() []string {
	return slices.Concat(
		v.byClass[classBlocksReading],
		v.byClass[classStrict],
		v.byClass[classWarn],
		v.byClass[classIrreversible],
	)
}

func desiredConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              StreamName,
		Subjects:          []string{allSubjects},
		Retention:         jetstream.LimitsPolicy,
		MaxMsgs:           MaxGrants,
		MaxBytes:          MaxBucketBytes,
		Discard:           jetstream.DiscardNew,
		MaxMsgsPerSubject: keysPerSubject,
		MaxMsgSize:        MaxMessageBytes,
		Storage:           jetstream.FileStorage,
		Replicas:          replicas,
		Duplicates:        MinDuplicates,
		DenyDelete:        true,
	}
}

func checkConfig(desired, actual *jetstream.StreamConfig) configVerdict {
	var verdict configVerdict
	verdict.checkGrantShaping(desired, actual)
	verdict.checkWriteContract(desired, actual)
	verdict.checkPlacement(desired, actual)
	verdict.checkIrreversible(actual)
	return verdict
}

func (v *configVerdict) note(class fieldClass, name string, differs bool) {
	if differs {
		v.byClass[class] = append(v.byClass[class], name)
	}
}

func (v *configVerdict) checkGrantShaping(desired, actual *jetstream.StreamConfig) {
	v.note(classBlocksReading, "Subjects", !slices.Equal(desired.Subjects, actual.Subjects))
	v.note(classBlocksReading, "Sources", !reflect.DeepEqual(desired.Sources, actual.Sources))
	v.note(classBlocksReading, "Mirror", !reflect.DeepEqual(desired.Mirror, actual.Mirror))
	v.note(classBlocksReading, "SubjectTransform", !reflect.DeepEqual(desired.SubjectTransform, actual.SubjectTransform))
	v.note(classBlocksReading, "MaxMsgsPerSubject", desired.MaxMsgsPerSubject != actual.MaxMsgsPerSubject)
	v.note(classBlocksReading, "Retention", desired.Retention != actual.Retention)
	v.note(classBlocksReading, "MaxAge", desired.MaxAge != actual.MaxAge)
	v.note(classBlocksReading, "AllowMsgTTL", desired.AllowMsgTTL != actual.AllowMsgTTL)
	v.note(classBlocksReading, "AllowMsgCounter", desired.AllowMsgCounter != actual.AllowMsgCounter)
	v.note(classBlocksReading, "AllowMsgSchedules", desired.AllowMsgSchedules != actual.AllowMsgSchedules)
	v.note(classBlocksReading, "MaxMsgs", desired.MaxMsgs != actual.MaxMsgs)
	v.note(classBlocksReading, "MaxBytes", desired.MaxBytes != actual.MaxBytes)
	v.note(classBlocksReading, "MaxMsgSize", desired.MaxMsgSize != actual.MaxMsgSize)
}

func (v *configVerdict) checkWriteContract(desired, actual *jetstream.StreamConfig) {
	v.note(classStrict, "NoAck", desired.NoAck != actual.NoAck)
	v.note(classStrict, "PersistMode", desired.PersistMode != actual.PersistMode)
	v.note(classStrict, "RePublish", !reflect.DeepEqual(desired.RePublish, actual.RePublish))
	v.note(classStrict, "AllowAtomicPublish", desired.AllowAtomicPublish != actual.AllowAtomicPublish)
	v.note(classStrict, "AllowBatchPublish", desired.AllowBatchPublish != actual.AllowBatchPublish)
	v.note(classStrict, "SubjectDeleteMarkerTTL", desired.SubjectDeleteMarkerTTL != actual.SubjectDeleteMarkerTTL)
	v.note(classStrict, "DiscardNewPerSubject", desired.DiscardNewPerSubject != actual.DiscardNewPerSubject)
	v.note(classStrict, "FirstSeq", desired.FirstSeq != actual.FirstSeq)
	v.note(classStrict, "MirrorDirect", desired.MirrorDirect != actual.MirrorDirect)
	v.note(classStrict, "Duplicates", actual.Duplicates < MinDuplicates)
	v.note(classStrict, "Discard", desired.Discard != actual.Discard)
	v.note(classStrict, "AllowRollup", desired.AllowRollup != actual.AllowRollup)
}

func (v *configVerdict) checkPlacement(desired, actual *jetstream.StreamConfig) {
	v.note(classWarn, "Replicas", desired.Replicas != actual.Replicas)
	v.note(classWarn, "Placement", !reflect.DeepEqual(desired.Placement, actual.Placement))
	v.note(classWarn, "Compression", desired.Compression != actual.Compression)
	v.note(classWarn, "Storage", desired.Storage != actual.Storage)
	v.note(classWarn, "AllowDirect", desired.AllowDirect != actual.AllowDirect)
	v.note(classWarn, "DenyDelete", desired.DenyDelete != actual.DenyDelete)
}

func (v *configVerdict) checkIrreversible(actual *jetstream.StreamConfig) {
	v.note(classIrreversible, "DenyPurge", actual.DenyPurge)
	v.note(classIrreversible, "Sealed", actual.Sealed)
}
