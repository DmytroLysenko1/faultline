package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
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
