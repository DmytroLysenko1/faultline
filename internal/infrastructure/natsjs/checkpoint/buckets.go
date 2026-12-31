package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	pointerHistory    = 1
	unlimited         = -1
	kvSubjectPrefix   = "$KV."
	objStreamPrefix   = "OBJ_"
	objSubjectPrefix  = "$O."
	chunkSubjectPart  = ".C."
	metaSubjectPart   = ".M."
	bucketAttempt     = 2 * time.Second
	bucketFirstWait   = 100 * time.Millisecond
	bucketMaxWait     = time.Second
	subjectWildcardGT = ">"
	subjectFilterAll  = ".>"
)

type buckets struct {
	pointers jetstream.KeyValue
	objects  jetstream.ObjectStore
	read     jetstream.Stream
	bucket   jetstream.Stream
	control  jetstream.JetStream
	data     jetstream.JetStream
	stream   string
	prefix   string
	object   string
	window   time.Duration
}

func bind(
	ctx context.Context,
	control, data jetstream.JetStream,
	options *Options,
	window time.Duration,
) (buckets, error) {
	var bound buckets
	err := retrying(ctx, func(attempt context.Context) error {
		var err error
		bound, err = bindOnce(attempt, control, data, options)
		return err
	})
	if err != nil {
		return buckets{}, fmt.Errorf("bind checkpoint buckets: %w", err)
	}
	bound.window = window
	return bound, nil
}

func bindOnce(ctx context.Context, control, data jetstream.JetStream, options *Options) (buckets, error) {
	kv, err := control.KeyValue(ctx, PointerBucket)
	if err != nil {
		return buckets{}, err
	}
	objects, err := data.ObjectStore(ctx, options.objectBucket())
	if err != nil {
		return buckets{}, err
	}
	read, written, err := bucketStreams(ctx, control, data, options.objectBucket())
	if err != nil {
		return buckets{}, err
	}
	return buckets{
		pointers: kv,
		objects:  objects,
		read:     read,
		bucket:   written,
		control:  control,
		data:     data,
		stream:   options.Topology.Stream(options.Partition),
		prefix:   objSubjectPrefix + options.objectBucket(),
		object:   objStreamPrefix + options.objectBucket(),
	}, nil
}

func bucketStreams(ctx context.Context, control, data jetstream.JetStream, bucket string) (
	jetstream.Stream, jetstream.Stream, error,
) {
	read, err := data.Stream(ctx, objStreamPrefix+bucket)
	if err != nil {
		return nil, nil, err
	}
	written, err := control.Stream(ctx, objStreamPrefix+bucket)
	if err != nil {
		return nil, nil, err
	}
	return read, written, nil
}

func (b *buckets) chunkAt(ctx context.Context, subject string, sequence uint64) (*jetstream.RawStreamMsg, error) {
	return b.read.GetMsg(ctx, sequence, jetstream.WithGetMsgSubject(subject))
}

func (b *buckets) subjects(ctx context.Context) (map[string]uint64, error) {
	info, err := b.bucket.Info(ctx, jetstream.WithSubjectFilter(b.prefix+subjectFilterAll))
	if err != nil {
		return nil, err
	}
	return info.State.Subjects, nil
}

func (b *buckets) describe(ctx context.Context) (*jetstream.StreamInfo, error) {
	stream, err := b.control.Stream(ctx, b.stream)
	if err != nil {
		return nil, err
	}
	return stream.CachedInfo(), nil
}

func pointerConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              natsjs.KVStreamPrefix + PointerBucket,
		Subjects:          []string{kvSubjectPrefix + PointerBucket + "." + subjectWildcardGT},
		MaxMsgsPerSubject: pointerHistory,
		MaxBytes:          unlimited,
		MaxMsgSize:        unlimited,
		MaxMsgs:           unlimited,
		MaxConsumers:      unlimited,
		Storage:           jetstream.FileStorage,
		Replicas:          replicas,
		AllowRollup:       true,
		DenyDelete:        true,
		Duplicates:        dedupWindow,
		Discard:           jetstream.DiscardNew,
		AllowDirect:       false,
	}
}

func objectConfig(options *Options, window time.Duration) jetstream.StreamConfig {
	bucket := objSubjectPrefix + options.objectBucket()
	return jetstream.StreamConfig{
		Name: objStreamPrefix + options.objectBucket(),
		Subjects: []string{
			bucket + chunkSubjectPart + subjectWildcardGT,
			bucket + metaSubjectPart + subjectWildcardGT,
		},
		MaxBytes:          options.MaxBytes,
		MaxMsgsPerSubject: unlimited,
		Storage:           jetstream.FileStorage,
		Replicas:          options.Topology.Replicas,
		Discard:           jetstream.DiscardNew,
		AllowRollup:       true,
		AllowDirect:       false,
		Duplicates:        window,
	}
}

type bucketWant struct {
	config       jetstream.StreamConfig
	holdsObjects bool
}

func bucketWants(options *Options, window time.Duration) []bucketWant {
	return []bucketWant{
		{
			config: pointerConfig(options.Topology.Replicas),
		},
		{
			config:       objectConfig(options, window),
			holdsObjects: true,
		},
	}
}

func StreamConfigs(options *Options) []jetstream.StreamConfig {
	wants := bucketWants(options, dedupWindow)
	configs := make([]jetstream.StreamConfig, 0, len(wants))
	for i := range wants {
		configs = append(configs, wants[i].config)
	}
	return configs
}

func prepareBuckets(
	ctx context.Context,
	js jetstream.JetStream,
	options *Options,
	window time.Duration,
) ([]natsjs.Drift, error) {
	var drifts []natsjs.Drift
	wants := bucketWants(options, window)
	for i := range wants {
		found, err := checkBucket(ctx, js, &wants[i])
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", wants[i].config.Name, err)
		}
		drifts = append(drifts, found...)
	}
	return drifts, nil
}

func ensureStream(ctx context.Context, js jetstream.JetStream, want *bucketWant) ([]natsjs.Drift, error) {
	drifts, err := reconcile(ctx, js, want)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return createStream(ctx, js, want)
	}
	return drifts, err
}

func createStream(ctx context.Context, js jetstream.JetStream, want *bucketWant) ([]natsjs.Drift, error) {
	refusal := natsjs.CreateStream(ctx, js, &want.config)
	if refusal == nil {
		return nil, nil
	}
	info, err := natsjs.FoundAfterRefusal(ctx, js, want.config.Name, refusal)
	if err != nil {
		return nil, err
	}
	return fit(ctx, js, want, info)
}

func reconcile(ctx context.Context, js jetstream.JetStream, want *bucketWant) ([]natsjs.Drift, error) {
	info, err := natsjs.StreamInfo(ctx, js, want.config.Name)
	if err != nil {
		return nil, err
	}
	return fit(ctx, js, want, info)
}

func fit(
	ctx context.Context,
	js jetstream.JetStream,
	want *bucketWant,
	info *jetstream.StreamInfo,
) ([]natsjs.Drift, error) {
	if err := want.drift(&info.Config); err != nil {
		return nil, err
	}
	return resize(ctx, js, info, &want.config)
}

func (w *bucketWant) drift(have *jetstream.StreamConfig) error {
	if err := checkDrift(have, &w.config); err != nil {
		return err
	}
	if err := checkAgeDrift(have, &w.config); err != nil {
		return err
	}
	if !w.holdsObjects {
		return nil
	}
	return checkObjectDrift(have, &w.config)
}

func checkDrift(have, want *jetstream.StreamConfig) error {
	if have.Storage != want.Storage || have.Replicas != want.Replicas || have.AllowDirect != want.AllowDirect {
		return fmt.Errorf("%w: %s has storage %s, %d replicas, direct %t; want %s, %d, %t", ErrBucketDrift, want.Name,
			have.Storage, have.Replicas, have.AllowDirect, want.Storage, want.Replicas, want.AllowDirect)
	}
	return nil
}

func checkAgeDrift(have, want *jetstream.StreamConfig) error {
	if have.MaxAge != want.MaxAge {
		return fmt.Errorf("%w: %s has max age %s; want %s", ErrBucketDrift, want.Name, have.MaxAge, want.MaxAge)
	}
	return nil
}

func checkObjectDrift(have, want *jetstream.StreamConfig) error {
	if have.Discard != want.Discard || have.MaxMsgsPerSubject != want.MaxMsgsPerSubject {
		return fmt.Errorf("%w: %s has discard %s, %d per subject; want %s, %d", ErrBucketDrift, want.Name,
			have.Discard, have.MaxMsgsPerSubject, want.Discard, want.MaxMsgsPerSubject)
	}
	return nil
}

func resize(
	ctx context.Context,
	js jetstream.JetStream,
	info *jetstream.StreamInfo,
	want *jetstream.StreamConfig,
) ([]natsjs.Drift, error) {
	overused := natsjs.UsedAbove(want.Name, want.MaxBytes, natsjs.StoredBytes(info))
	target := info.Config
	target.Duplicates = want.Duplicates
	if overused == nil {
		target.MaxBytes = want.MaxBytes
	}
	if !limitsChanged(&info.Config, &target) {
		return overused, nil
	}
	if err := updateStream(ctx, js, &target); err != nil {
		return nil, err
	}
	return overused, nil
}

func limitsChanged(have, target *jetstream.StreamConfig) bool {
	return have.MaxBytes != target.MaxBytes || have.Duplicates != target.Duplicates
}

func updateStream(ctx context.Context, js jetstream.JetStream, config *jetstream.StreamConfig) error {
	return retrying(ctx, func(attempt context.Context) error {
		_, err := js.UpdateStream(attempt, *config)
		return err
	})
}

func retrying(ctx context.Context, call func(attempt context.Context) error) error {
	return retry.Do(ctx, &retry.Policy{
		Attempt:   bucketAttempt,
		FirstWait: bucketFirstWait,
		MaxWait:   bucketMaxWait,
		Retryable: natsjs.Temporary,
	}, call)
}
