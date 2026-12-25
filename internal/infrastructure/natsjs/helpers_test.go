package natsjs_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	connectTimeout   = 2 * time.Second
	dialDeadline     = 500 * time.Millisecond
	publishBudget    = 2 * time.Second
	singleNode       = 1
	threeNodes       = 3
	secondVersion    = 2
	onePartition     = 1
	smallRecordBytes = 64
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const connName = "faultline-test"

func optionsFor(tb testing.TB, urls []string) *natsjs.ConnOptions {
	tb.Helper()
	options := unidentifiedOptionsFor(urls)
	options.CredsFile = natsjstest.WriteCreds(tb)
	return options
}

func patientOptionsFor(tb testing.TB, urls []string) *natsjs.ConnOptions {
	tb.Helper()
	options := optionsFor(tb, urls)
	options.ConnectTimeout = natsjstest.SettleWithin
	return options
}

func unidentifiedOptionsFor(urls []string) *natsjs.ConnOptions {
	return &natsjs.ConnOptions{
		URLs:           urls,
		Name:           connName,
		ConnectTimeout: connectTimeout,
		Clock:          clock.System{},
	}
}

func dial(t *testing.T, cluster *natsjstest.Cluster) *natsjs.Conn {
	t.Helper()
	return dialURLs(t, cluster.URLs())
}

func dialURLs(t *testing.T, urls []string) *natsjs.Conn {
	t.Helper()
	return natsunittest.Dial(t, optionsFor(t, urls))
}

func silentEndpoints(t *testing.T) ([]*natsjstest.Endpoint, []string) {
	t.Helper()
	silent := []*natsjstest.Endpoint{
		natsjstest.SilentEndpoint(t),
		natsjstest.SilentEndpoint(t),
		natsjstest.SilentEndpoint(t),
	}
	return silent, lo.Map(silent, func(endpoint *natsjstest.Endpoint, _ int) string {
		return endpoint.URL
	})
}

func acceptedBy(endpoints []*natsjstest.Endpoint) []int64 {
	return lo.Map(endpoints, func(endpoint *natsjstest.Endpoint, _ int) int64 {
		return endpoint.Accepted()
	})
}

func rawConn(t *testing.T, cluster *natsjstest.Cluster) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(cluster.URLs()[0])
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func rawJetStream(t *testing.T, cluster *natsjstest.Cluster) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(rawConn(t, cluster))
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return js
}

func ensured(t *testing.T, cluster *natsjstest.Cluster, topology natsjs.Topology) *natsjs.Conn {
	t.Helper()
	conn := dial(t, cluster)
	if err := conn.EnsureTopology(t.Context(), topology); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	publisher := publisherOf(t, conn, topology)
	natsjstest.AwaitStreamServes(t, publisher.JetStream, publisher.Subjects...)
	return conn
}

func publisherOf(t *testing.T, conn *natsjs.Conn, topology natsjs.Topology) *natsjs.Publisher {
	t.Helper()
	publisher, err := conn.Publisher(topology)
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	return publisher
}

func publishOnce(t *testing.T, publisher *natsjs.Publisher, partition uint16, data []byte, msgID string,
) (bool, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), publishBudget)
	defer cancel()
	return publisher.Publish(ctx, partition, data, msgID)
}
