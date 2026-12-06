package leasetest

import (
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

const FirstPartitionKey = "processor.p0"

func Bucket(tb testing.TB, js jetstream.JetStream) jetstream.KeyValue {
	tb.Helper()
	kv, err := js.KeyValue(tb.Context(), lease.Bucket)
	if err != nil {
		tb.Fatalf("lease bucket: %v", err)
	}
	return kv
}

func FirstKeyExists(tb testing.TB, js jetstream.JetStream) bool {
	tb.Helper()
	_, err := Bucket(tb, js).Get(tb.Context(), FirstPartitionKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		tb.Fatalf("get lease key: %v", err)
	}
	return true
}
