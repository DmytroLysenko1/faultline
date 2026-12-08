package main

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	instanceSuffix   = rightstest.InstanceSuffix
	ingesterInstance = rights.IngesterName + instanceSuffix
	linkSeparator    = rightstest.LinkSeparator
)

func instanceOf(user string) string {
	return rightstest.Instance(user)
}

func rightsByClientName(clientName string) (natsjstest.Rights, bool) {
	return rightstest.ByClientName(clientName)
}

func startNATS(t *testing.T, nodes int, configure ...func(*server.Options)) *natsjstest.Cluster {
	t.Helper()
	return rightstest.StartNATS(t, nodes, configure...)
}

func withIdentity(t *testing.T, values map[string]string, user string) map[string]string {
	t.Helper()
	identified := maps.Clone(values)
	identified[envInstance] = instanceOf(user)
	identified[envNATSCredsFile] = natsjstest.WriteCreds(t)
	identified[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(user)
	identified[envDirectoryAPIPrefix] = string(natsjs.LocalAPIPrefix)
	return identified
}

func identityEnv(t *testing.T, user string) []string {
	t.Helper()
	identity := withIdentity(t, map[string]string{}, user)
	return lo.Map(slices.Sorted(maps.Keys(identity)), func(name string, _ int) string {
		return name + "=" + identity[name]
	})
}

func credsValues(t *testing.T, url, user string, extra map[string]string) map[string]string {
	t.Helper()
	values := processorEnvironment(t, extra)
	values[envNATSURL] = url
	return withIdentity(t, values, user)
}

func provisioned(t *testing.T, values map[string]string) {
	t.Helper()
	asProvisioner := withIdentity(t, values, rights.ProvisionerName)
	if _, set := asProvisioner[envCheckpointDir]; !set {
		asProvisioner[envCheckpointDir] = t.TempDir()
	}
	if got := provisionWithValues(asProvisioner); got.Code != exitOK {
		t.Fatalf("provision = %d, want %d:\n%s", got.Code, exitOK, got.Stderr)
	}
}

func startProvisioned(t *testing.T, nodes int, values map[string]string) *natsjstest.Cluster {
	t.Helper()
	cluster := startNATS(t, nodes)
	values[envNATSURL] = strings.Join(cluster.URLs(), urlSeparator)
	provisioned(t, values)
	return cluster
}

func natsSetup(t *testing.T, user string, urls ...string) *natsConfig {
	t.Helper()
	cfg := &natsConfig{
		URLs:           urls,
		CredsFile:      natsjstest.WriteCreds(t),
		ConnectTimeout: testConnectTimeout,
		Instance:       instanceOf(user),
		APIPrefix:      natsjs.LocalAPIPrefix,
		InboxPrefix:    natsjs.RoleInboxPrefix(user),
	}
	cfg.Settings = natsunittest.Settings(t, cfg.connOptions(clock.System{}))
	return cfg
}

func provisionedNATS(t *testing.T) *natsjstest.Cluster {
	t.Helper()
	return startProvisioned(t, singleNATSNode, processorEnvironment(t, nil))
}
