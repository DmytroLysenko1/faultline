package main

import (
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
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

func ensureStreams(t *testing.T, urls ...string) {
	t.Helper()
	rightstest.EnsureStreams(t, urls...)
}

func apiAddressOf(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	return rolestacktest.ListeningAddress(t, logs.Records(t), apiunit.Component)
}

func otlpAddressOf(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	return rolestacktest.ListeningAddress(t, logs.Records(t), otlpunit.Component)
}

func otlpHTTPAddressOf(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	return rolestacktest.ListeningAddress(t, logs.Records(t), otlpunit.ComponentHTTP)
}

func graphsOf(t *testing.T, logs *logtest.Buffer) faultlinev1connect.GraphServiceClient {
	t.Helper()
	return faultlinev1connect.NewGraphServiceClient(h2cClient(t), "http://"+apiAddressOf(t, logs), connect.WithGRPC())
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

func layerOf(tb testing.TB) func(rolestack.Layer, error) rolestack.Layer {
	return func(layer rolestack.Layer, err error) rolestack.Layer {
		tb.Helper()
		if err != nil {
			tb.Fatalf("layer: %v", err)
		}
		return layer
	}
}

func journalsOf(tb testing.TB) func(rolestack.Layer, *natsunit.Journals, error) (rolestack.Layer, *natsunit.Journals) {
	return func(layer rolestack.Layer, journals *natsunit.Journals, err error) (rolestack.Layer, *natsunit.Journals) {
		tb.Helper()
		if err != nil {
			tb.Fatalf("journalLayer: %v", err)
		}
		return layer, journals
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
