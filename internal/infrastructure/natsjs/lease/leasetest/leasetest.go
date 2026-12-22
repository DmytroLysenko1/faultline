package leasetest

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

const (
	FirstPartitionKey = "processor.p0"
	Intruder          = "intruder/1"
)

func Bucket(tb testing.TB, js jetstream.JetStream) jetstream.KeyValue {
	tb.Helper()
	kv, err := js.KeyValue(tb.Context(), lease.Bucket)
	if err != nil {
		tb.Fatalf("lease bucket: %v", err)
	}
	return kv
}

func FirstKeyHolder(tb testing.TB, js jetstream.JetStream) (string, bool) {
	tb.Helper()
	entry, err := Bucket(tb, js).Get(tb.Context(), FirstPartitionKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return "", false
	}
	if err != nil {
		tb.Fatalf("get lease key: %v", err)
	}
	return string(entry.Value()), true
}

func FirstKeyExists(tb testing.TB, js jetstream.JetStream) bool {
	tb.Helper()
	_, found := FirstKeyHolder(tb, js)
	return found
}

func PlantFirstKey(tb testing.TB, js jetstream.JetStream, owner string) {
	tb.Helper()
	if _, err := Bucket(tb, js).Put(tb.Context(), FirstPartitionKey, []byte(owner)); err != nil {
		tb.Fatalf("plant the lease of %s: %v", owner, err)
	}
}

func FirstKeyOwner(tb testing.TB, js jetstream.JetStream) string {
	tb.Helper()
	holder, found := FirstKeyHolder(tb, js)
	if !found {
		tb.Fatalf("lease key %s is absent", FirstPartitionKey)
	}
	return holder
}

func WatchFirstKey(tb testing.TB, js jetstream.JetStream) jetstream.KeyWatcher {
	tb.Helper()
	watcher, err := Bucket(tb, js).Watch(context.WithoutCancel(tb.Context()), FirstPartitionKey, jetstream.UpdatesOnly())
	if err != nil {
		tb.Fatalf("watch the lease key: %v", err)
	}
	tb.Cleanup(func() {
		if err := watcher.Stop(); err != nil {
			tb.Errorf("stop the lease watch: %v", err)
		}
	})
	return watcher
}
