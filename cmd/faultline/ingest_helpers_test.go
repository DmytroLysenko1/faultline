package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const (
	testStreamBytes   = rightstest.StreamBytes
	testPublishBudget = 2 * time.Second
	readyPath         = "/readyz"
)

func testTopology() natsjs.Topology {
	return rightstest.Topology()
}

func testJournalOptions() *journal.Options {
	return &journal.Options{
		Tenant:         defaultTenant,
		Topology:       testTopology(),
		PublishTimeout: testPublishBudget,
		Clock:          clock.System{},
	}
}

func dialTest(t *testing.T, urls ...string) *natsjs.Conn {
	t.Helper()
	return natsunittest.Dial(t, natsSetup(t, rights.ProvisionerName, urls...).connOptions(clock.System{}, nil))
}

func ensureStreams(t *testing.T, urls ...string) {
	t.Helper()
	rightstest.EnsureStreams(t, urls...)
}

func publishingLayers(t *testing.T, cfg *natsConfig, life *rolestack.Lifecycle, logs *logtest.Buffer) []rolestack.Layer {
	t.Helper()
	conn, conns := connsOf(t)(connLayer(
		cfg,
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		life,
		logtest.Logger(logs),
	))
	published, _ := journalLayer(conns, testJournalOptions(), life, logtest.Logger(logs))
	return []rolestack.Layer{conn, published}
}

func statusOf(t *testing.T, address, path string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+path, http.NoBody)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0
	}
	if err := response.Body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
	return response.StatusCode
}

func stackOf(tb testing.TB) func(*rolestack.Stack, error) *rolestack.Stack {
	return func(role *rolestack.Stack, err error) *rolestack.Stack {
		tb.Helper()
		if err != nil {
			tb.Fatalf("build stack: %v", err)
		}
		return role
	}
}

func connsOf(tb testing.TB) func(rolestack.Layer, *natsunit.Conns, error) (rolestack.Layer, *natsunit.Conns) {
	return func(layer rolestack.Layer, conns *natsunit.Conns, err error) (rolestack.Layer, *natsunit.Conns) {
		tb.Helper()
		if err != nil {
			tb.Fatalf("connLayer: %v", err)
		}
		return layer, conns
	}
}
