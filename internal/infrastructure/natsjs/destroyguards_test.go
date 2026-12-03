package natsjs_test

import (
	"context"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	keptConsumer   = "reader"
	probeConsumer  = "zz-probe"
	pointersBucket = "checkpoint_pointers"
	canaryStream   = "zz-probe"
	seededMessages = 3
)

type streamState struct {
	Messages  uint64
	Consumers []string
}

func seededStreams() map[string]streamState {
	return map[string]streamState{
		"KV_leases": {
			Messages:  seededMessages,
			Consumers: []string{keptConsumer, probeConsumer},
		},
		"KV_checkpoint_pointers": {
			Messages:  seededMessages,
			Consumers: []string{keptConsumer, probeConsumer},
		},
		"DLQ": {
			Messages:  seededMessages,
			Consumers: []string{keptConsumer, probeConsumer},
		},
		canaryStream: {
			Messages:  seededMessages,
			Consumers: []string{keptConsumer, probeConsumer},
		},
	}
}

func seedBucket(t *testing.T, js jetstream.JetStream, bucket string) string {
	t.Helper()
	kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket: bucket,
	})
	if err != nil {
		t.Fatalf("create bucket %s: %v", bucket, err)
	}
	for _, key := range []string{"p0", "p1", "p2"} {
		if _, err := kv.PutString(t.Context(), key, "kept"); err != nil {
			t.Fatalf("put %s/%s: %v", bucket, key, err)
		}
	}
	return "KV_" + bucket
}

func seedStream(t *testing.T, js jetstream.JetStream, name string) string {
	t.Helper()
	subject := name + ".seed"
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     name,
		Subjects: []string{subject},
	}); err != nil {
		t.Fatalf("create stream %s: %v", name, err)
	}
	for range seededMessages {
		if _, err := js.Publish(t.Context(), subject, []byte("kept")); err != nil {
			t.Fatalf("publish %s: %v", subject, err)
		}
	}
	return name
}

func addReaders(t *testing.T, js jetstream.JetStream, stream string) {
	t.Helper()
	for _, durable := range []string{keptConsumer, probeConsumer} {
		if _, err := js.CreateConsumer(t.Context(), stream, jetstream.ConsumerConfig{
			Durable: durable,
		}); err != nil {
			t.Fatalf("create consumer %s on %s: %v", durable, stream, err)
		}
	}
}

func stateOf(t *testing.T, js jetstream.JetStream, names []string) map[string]streamState {
	t.Helper()
	states := map[string]streamState{}
	for _, name := range names {
		stream, err := js.Stream(t.Context(), name)
		if err != nil {
			t.Fatalf("stream %s: %v", name, err)
		}
		info, err := stream.Info(t.Context())
		if err != nil {
			t.Fatalf("info %s: %v", name, err)
		}
		states[name] = streamState{
			Messages:  info.State.Msgs,
			Consumers: consumerNames(t, stream),
		}
	}
	return states
}

func consumerNames(t *testing.T, stream jetstream.Stream) []string {
	t.Helper()
	lister := stream.ConsumerNames(t.Context())
	var names []string
	for name := range lister.Name() {
		names = append(names, name)
	}
	if err := lister.Err(); err != nil {
		t.Fatalf("consumer names: %v", err)
	}
	return slices.Sorted(slices.Values(names))
}

func TestTheDestroyGuardsOpenWithoutTheirDenyAndDestroyNothing(t *testing.T) {
	tests := []struct {
		name  string
		nodes int
	}{
		{
			name:  "one node",
			nodes: singleNode,
		},
		{
			name:  "three nodes",
			nodes: threeNodes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			link := startSubscriber(t, &subscribeArgs{
				nodes: tt.nodes,
			})
			js, streams := seededDestroyTargets(t, link)
			targets := slices.Concat(
				natsjs.DestroyGuards(guardedBucket, pointersBucket),
				natsjs.PublishOnlyGuards(natsjs.ProbeScope{}),
			)
			ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
			defer cancel()

			probe, err := natsjs.ProbeWriteDenied(ctx, link, targets)

			if got := errorKind(err); got != errorOpen {
				t.Errorf("err = %v (%s), want %s", err, got, errorOpen)
			}
			assertOpen(t, probe, []string{
				"$JS.API.STREAM.MSG.DELETE.zz-probe",
				"$JS.API.STREAM.PURGE.DLQ",
				"$JS.API.CONSUMER.DELETE.DLQ.zz-probe/absent",
				"$JS.API.STREAM.PURGE.KV_leases",
				"$JS.API.CONSUMER.DELETE.KV_leases.zz-probe/absent",
				"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
				"$JS.API.CONSUMER.DELETE.KV_checkpoint_pointers.zz-probe/absent",
				"$JS.API.STREAM.PURGE.zz-probe",
				"$JS.API.CONSUMER.DELETE.zz-probe.zz-probe/absent",
			})
			if diff := cmp.Diff(seededStreams(), stateOf(t, js, streams)); diff != "" {
				t.Errorf("streams after the probe (-want +got):\n%s", diff)
			}
		})
	}
}

func seededDestroyTargets(t *testing.T, link *natsjs.Link) (jetstream.JetStream, []string) {
	t.Helper()
	js, err := jetstream.New(link.NATS)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	streams := []string{
		seedBucket(t, js, guardedBucket),
		seedBucket(t, js, pointersBucket),
		seedStream(t, js, "DLQ"),
		seedStream(t, js, canaryStream),
	}
	for _, stream := range streams {
		addReaders(t, js, stream)
	}
	return js, streams
}

func assertOpen(t *testing.T, probe natsjs.WriteProbe, want []string) {
	t.Helper()
	got := natsjs.WriteProbe{
		Open:       slices.Sorted(slices.Values(probe.Open)),
		Unresolved: probe.Unresolved,
	}
	expected := natsjs.WriteProbe{
		Open: slices.Sorted(slices.Values(want)),
	}
	if diff := cmp.Diff(expected, got); diff != "" {
		t.Errorf("probe (-want +got):\n%s", diff)
	}
}
