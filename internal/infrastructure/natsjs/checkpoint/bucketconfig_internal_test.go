package checkpoint

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	referenceKV      = "reference_kv"
	referenceObjects = "reference_objects"
)

type bucketShape struct {
	Storage           jetstream.StorageType
	Replicas          int
	Discard           jetstream.DiscardPolicy
	AllowRollup       bool
	DenyDelete        bool
	MaxMsgsPerSubject int64
	AllowDirect       bool
}

func openBuckets(
	ctx context.Context,
	control, data jetstream.JetStream,
	options *Options,
	window time.Duration,
) (buckets, error) {
	if _, err := ensureBuckets(ctx, control, options, window); err != nil {
		return buckets{}, err
	}
	return bind(ctx, control, data, options, window)
}

func shapeOfStream(config *jetstream.StreamConfig) bucketShape {
	return bucketShape{
		Storage:           config.Storage,
		Replicas:          config.Replicas,
		Discard:           config.Discard,
		AllowRollup:       config.AllowRollup,
		DenyDelete:        config.DenyDelete,
		MaxMsgsPerSubject: config.MaxMsgsPerSubject,
		AllowDirect:       config.AllowDirect,
	}
}

func TestTheBucketsAreWhatNATSWouldCreateButReadAtTheLeader(t *testing.T) {
	js := connect(t, natsjstest.Start(t, 1).URLs()[0])
	options := testOptions()
	_, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: referenceKV, History: pointerHistory,
		Storage: jetstream.FileStorage, Replicas: testReplicas})
	if err != nil {
		t.Fatalf("reference kv: %v", err)
	}
	_, err = js.CreateObjectStore(t.Context(), jetstream.ObjectStoreConfig{Bucket: referenceObjects,
		Storage: jetstream.FileStorage, Replicas: testReplicas, MaxBytes: testMaxBytes})
	if err != nil {
		t.Fatalf("reference objects: %v", err)
	}
	if _, err := openBuckets(t.Context(), js, js, options, dedupWindow); err != nil {
		t.Fatalf("open buckets: %v", err)
	}
	tests := []struct {
		name string
		args jetstream.StreamConfig
		want jetstream.StreamConfig
	}{
		{
			name: "pointers",
			args: streamConfigOf(t, js, natsjs.KVStreamPrefix+PointerBucket),
			want: streamConfigOf(t, js, natsjs.KVStreamPrefix+referenceKV),
		},
		{
			name: "objects",
			args: streamConfigOf(t, js, objStreamPrefix+options.objectBucket()),
			want: streamConfigOf(t, js, objStreamPrefix+referenceObjects),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := shapeOfStream(&tt.want)
			want.AllowDirect = false
			if diff := cmp.Diff(want, shapeOfStream(&tt.args)); diff != "" {
				t.Errorf("bucket mismatch (-nats.go, direct reads off +ours):\n%s", diff)
			}
		})
	}
}

func TestTheListedStreamsAreTheOnesProvisionCreates(t *testing.T) {
	url := natsjstest.Start(t, 1).URLs()[0]
	js := connect(t, url)
	options := testOptions()
	if _, err := ensureBuckets(t.Context(), js, options, dedupWindow); err != nil {
		t.Fatalf("ensure buckets: %v", err)
	}

	listed := StreamConfigs(options)

	var created []jetstream.StreamConfig
	for _, name := range natsjstest.StreamNames(t, url) {
		created = append(created, streamConfigOf(t, js, name))
	}
	difftest.Assert(t, "limits and windows", limitsOf(created), limitsOf(listed))
}

type streamLimit struct {
	Name     string
	MaxBytes int64
	Window   time.Duration
}

func limitsOf(configs []jetstream.StreamConfig) []streamLimit {
	limits := make([]streamLimit, 0, len(configs))
	for i := range configs {
		limits = append(limits, streamLimit{
			Name:     configs[i].Name,
			MaxBytes: configs[i].MaxBytes,
			Window:   configs[i].Duplicates,
		})
	}
	return limits
}

func streamConfigOf(t *testing.T, js jetstream.JetStream, name string) jetstream.StreamConfig {
	t.Helper()
	stream, err := js.Stream(t.Context(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	return stream.CachedInfo().Config
}
