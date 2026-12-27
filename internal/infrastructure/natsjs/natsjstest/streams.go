package natsjstest

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	DriftedMaxAge           = time.Hour
	StreamAPIPrefix         = "$JS.API.STREAM."
	StreamPurgeAPIPrefix    = StreamAPIPrefix + "PURGE."
	StreamMsgGetAPIPrefix   = StreamAPIPrefix + "MSG.GET."
	StreamInfoAPIPrefix     = StreamAPIPrefix + "INFO."
	StreamCreateAPIPrefix   = StreamAPIPrefix + "CREATE."
	ConsumerCreateAPIPrefix = "$JS.API.CONSUMER.CREATE."
	ConsumerNextAPIPrefix   = "$JS.API.CONSUMER.MSG.NEXT."
	UnavailableAnswer       = `{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`
	DirectGetAPIPrefix      = "$JS.API.DIRECT.GET."
)

const CodeUnavailable jetstream.ErrorCode = 10008

func StreamInfo(tb testing.TB, url, name string) (*jetstream.StreamInfo, bool) {
	tb.Helper()
	stream, err := JetStream(tb, url).Stream(tb.Context(), name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, false
	}
	if err != nil {
		tb.Fatalf("stream %s: %v", name, err)
	}
	return stream.CachedInfo(), true
}

func EditStream(tb testing.TB, url, name string, change func(config *jetstream.StreamConfig)) {
	tb.Helper()
	info, found := StreamInfo(tb, url, name)
	if !found {
		tb.Fatalf("stream %s: %v", name, jetstream.ErrStreamNotFound)
	}
	config := info.Config
	change(&config)
	if _, err := JetStream(tb, url).UpdateStream(tb.Context(), config); err != nil {
		tb.Fatalf("update %s: %v", name, err)
	}
}

func DriftMaxAge(tb testing.TB, url, name string) {
	tb.Helper()
	EditStream(tb, url, name, func(config *jetstream.StreamConfig) {
		config.MaxAge = DriftedMaxAge
	})
}

func StreamNames(tb testing.TB, url string) []string {
	tb.Helper()
	var names []string
	listed := JetStream(tb, url).StreamNames(tb.Context())
	for name := range listed.Name() {
		names = append(names, name)
	}
	if err := listed.Err(); err != nil {
		tb.Fatalf("stream names: %v", err)
	}
	return names
}

func DropStream(tb testing.TB, url, name string) {
	tb.Helper()
	if err := JetStream(tb, url).DeleteStream(tb.Context(), name); err != nil {
		tb.Fatalf("delete %s: %v", name, err)
	}
}
