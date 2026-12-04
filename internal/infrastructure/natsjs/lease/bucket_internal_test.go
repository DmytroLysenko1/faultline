package lease

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	kvStreamPrefix  = "KV_"
	kvSubjectPrefix = "$KV."
)

const (
	embeddedTTL      = 6 * time.Second
	embeddedStep     = 200 * time.Millisecond
	embeddedLost     = time.Second
	embeddedElection = 400 * time.Millisecond
	shrunkMaxAge     = 3 * time.Second
	longMaxAge       = 12 * time.Second
	embeddedBound    = 10 * time.Second
	singleNode       = 1
	threeNodes       = 3
	firstKey         = keyPrefix + "0"
	heldValue        = "held"
	movedOnValue     = "moved-on"
)

func embeddedOptions(replicas int) *Options {
	options := productionOptions()
	options.Topology.Replicas = replicas
	options.TTL = embeddedTTL
	options.RenewEvery = embeddedStep
	options.RetryEvery = embeddedStep
	options.AttemptTime = embeddedStep
	options.LostAfter = embeddedLost
	options.Logger = slog.New(slog.DiscardHandler)
	options.electionBudget = embeddedElection
	return options
}

func embeddedBucket(t *testing.T, url string, replicas int) jetstream.KeyValue {
	t.Helper()
	js := natsjstest.JetStream(t, url)
	var kv jetstream.KeyValue
	natsjstest.Eventually(t, "the lease bucket", func(ctx context.Context) error {
		opened, err := openBucket(ctx, js, embeddedOptions(replicas))
		kv = opened.kv
		return err
	})
	return kv
}

func TestAMaxAgeThatFallsWhileAcquiringGivesTheKeyBack(t *testing.T) {
	tests := []struct {
		name    string
		args    opener
		wantErr error
	}{
		{
			name:    "a role that provisions",
			args:    openBucket,
			wantErr: ErrBucketDrift,
		},
		{
			name:    "a role with creds waits for provision",
			args:    provisionedBucket,
			wantErr: ErrNotProvisioned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode)
			ctx, cancel := context.WithTimeout(t.Context(), embeddedBound)
			defer cancel()
			js := natsjstest.JetStream(t, cluster.URLs()[0])
			embeddedBucket(t, cluster.URLs()[0], singleNode)
			opened, err := tt.args(ctx, js, embeddedOptions(singleNode))
			if err != nil {
				t.Fatalf("open bucket: %v", err)
			}
			shrink(t, ctx, js)

			_, err = claimConfirmed(ctx, opened, embeddedOptions(singleNode))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("claimConfirmed = %v, want %v", err, tt.wantErr)
			}
			if _, err := opened.kv.Get(ctx, firstKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Errorf("key after a refused acquire: %v, want it given back", err)
			}
		})
	}
}

func TestAProvisionedHolderCountsOnTheShorterMaxAge(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	ctx, cancel := context.WithTimeout(t.Context(), embeddedBound)
	defer cancel()
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	options := embeddedOptions(singleNode)
	options.TTL = longMaxAge
	bucketFor(t, ctx, cluster.URLs()[0], options)
	opened, err := provisionedBucket(ctx, js, embeddedOptions(singleNode))
	if err != nil {
		t.Fatalf("open bucket: %v", err)
	}

	held, err := claimConfirmed(ctx, opened, embeddedOptions(singleNode))

	if err != nil {
		t.Fatalf("claimConfirmed = %v, want the lease", err)
	}
	if held.maxAge != embeddedTTL {
		t.Errorf("the lease counts on a max age of %s, want the role's %s", held.maxAge, embeddedTTL)
	}
}

func bucketFor(t *testing.T, ctx context.Context, url string, options *Options) opening {
	t.Helper()
	opened, err := openBucket(ctx, natsjstest.JetStream(t, url), options)
	if err != nil {
		t.Fatalf("open bucket: %v", err)
	}
	return opened
}

func shrink(t *testing.T, ctx context.Context, operator jetstream.JetStream) {
	t.Helper()
	_, err := operator.UpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:   Bucket,
		TTL:      shrunkMaxAge,
		History:  keyHistory,
		Storage:  jetstream.FileStorage,
		Replicas: singleNode,
	})
	if err != nil {
		t.Fatalf("shrink max age: %v", err)
	}
}

type revisions struct {
	movedPast uint64
	current   uint64
}

type fidelityArgs struct {
	write func(ctx context.Context, kv jetstream.KeyValue, key string, at revisions) error
}

type fidelityWant struct {
	Value string
}

func TestNATSAnswersWhatTheFakeAnswers(t *testing.T) {
	tests := []struct {
		name    string
		args    fidelityArgs
		want    fidelityWant
		wantErr error
	}{
		{
			name: "an update at a revision the key has moved past is a revision mismatch",
			args: fidelityArgs{write: func(ctx context.Context, kv jetstream.KeyValue, key string, at revisions) error {
				_, err := kv.Update(ctx, key, []byte(heldValue), at.movedPast)
				return err
			}},
			want:    fidelityWant{Value: movedOnValue},
			wantErr: jetstream.ErrKeyRevisionMismatch,
		},
		{
			name: "a create of a held key is refused as existing",
			args: fidelityArgs{write: func(ctx context.Context, kv jetstream.KeyValue, key string, _ revisions) error {
				_, err := kv.Create(ctx, key, []byte(heldValue))
				return err
			}},
			want:    fidelityWant{Value: movedOnValue},
			wantErr: jetstream.ErrKeyExists,
		},
		{
			name: "a delete at a revision the key has moved past is a revision mismatch and keeps the key",
			args: fidelityArgs{write: func(ctx context.Context, kv jetstream.KeyValue, key string, at revisions) error {
				return deleterOf(kv)(ctx, key, at.movedPast)
			}},
			want:    fidelityWant{Value: movedOnValue},
			wantErr: jetstream.ErrKeyRevisionMismatch,
		},
		{
			name: "a delete at the key's revision removes it",
			args: fidelityArgs{write: func(ctx context.Context, kv jetstream.KeyValue, key string, at revisions) error {
				return deleterOf(kv)(ctx, key, at.current)
			}},
			want: fidelityWant{},
		},
	}
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(strconv.Itoa(nodes)+" nodes", func(t *testing.T) {
			url := natsjstest.Start(t, nodes).URLs()[0]
			kv := embeddedBucket(t, url, nodes)
			js := natsjstest.JetStream(t, url)
			natsjstest.AwaitStreamLeader(t, js, kvStreamPrefix+kv.Bucket())
			natsjstest.AwaitStreamServes(t, js, kvSubjectPrefix+kv.Bucket()+"."+keyPrefix+"probe")
			for i, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), embeddedBound)
					defer cancel()
					key := keyPrefix + strconv.Itoa(i)
					at := movedOn(t, ctx, kv, key)

					err := natsjstest.WhileSubjectInProcess(ctx, func() error {
						return tt.args.write(ctx, kv, key, at)
					})

					if !errors.Is(err, tt.wantErr) {
						t.Fatalf("err = %v, want %v", err, tt.wantErr)
					}
					if diff := cmp.Diff(tt.want, fidelityWant{Value: valueOf(t, ctx, kv, key)}); diff != "" {
						t.Errorf("key afterwards mismatch (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}

func movedOn(t *testing.T, ctx context.Context, kv jetstream.KeyValue, key string) revisions {
	t.Helper()
	var at revisions
	err := natsjstest.WhileSubjectInProcess(ctx, func() error {
		created, err := kv.Create(ctx, key, []byte(heldValue))
		at.movedPast = created
		return err
	})
	if err != nil {
		t.Fatalf("create %s: %v", key, err)
	}
	err = natsjstest.WhileSubjectInProcess(ctx, func() error {
		updated, err := kv.Update(ctx, key, []byte(movedOnValue), at.movedPast)
		at.current = updated
		return err
	})
	if err != nil {
		t.Fatalf("update %s: %v", key, err)
	}
	return at
}

func valueOf(t *testing.T, ctx context.Context, kv jetstream.KeyValue, key string) string {
	t.Helper()
	found, err := kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return ""
	}
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return string(found.Value())
}
