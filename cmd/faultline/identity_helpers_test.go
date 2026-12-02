package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	instanceSuffix    = "-test"
	ingesterInstance  = rights.IngesterName + instanceSuffix
	processorInstance = rights.ProcessorName + instanceSuffix
	linkSeparator     = "-"
	credsTemplate     = "-----BEGIN NATS USER JWT-----\n%s\n------END NATS USER JWT------\n\n" +
		"-----BEGIN USER NKEY SEED-----\n%s\n------END USER NKEY SEED------\n"
)

func instanceOf(user string) string {
	return user + instanceSuffix
}

func rightsByClientName(clientName string) (natsjstest.Rights, bool) {
	instance, _, linked := cutLast(clientName, linkSeparator)
	user, tested := strings.CutSuffix(instance, instanceSuffix)
	if !linked || !tested {
		return natsjstest.Rights{}, false
	}
	listed, found := rights.Lookup(user)
	return natsjstest.Rights{
		PublishDeny:    listed.PublishDeny,
		SubscribeAllow: listed.SubscribeAllow,
		SubscribeDeny:  listed.SubscribeDeny,
	}, found
}

func cutLast(value, separator string) (string, string, bool) {
	at := strings.LastIndex(value, separator)
	if at < 0 {
		return value, "", false
	}
	return value[:at], value[at+len(separator):], true
}

func namedAuth() func(*server.Options) {
	return natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: rightsByClientName,
	})
}

func startNATS(t *testing.T, nodes int, configure ...func(*server.Options)) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, nodes, append([]func(*server.Options){namedAuth()}, configure...)...)
}

func writeCreds(t *testing.T) string {
	t.Helper()
	user, err := nkeys.CreateUser()
	if err != nil {
		t.Fatalf("create a user key: %v", err)
	}
	seed, err := user.Seed()
	if err != nil {
		t.Fatalf("user seed: %v", err)
	}
	path := filepath.Join(t.TempDir(), credsFileName)
	if err := os.WriteFile(path, fmt.Appendf(nil, credsTemplate, natsjstest.FakeJWT, seed), credsFileMode); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	return path
}

func withIdentity(t *testing.T, values map[string]string, user string) map[string]string {
	t.Helper()
	identified := maps.Clone(values)
	identified[envInstance] = instanceOf(user)
	identified[envNATSCredsFile] = writeCreds(t)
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
	return &natsConfig{
		URLs:           urls,
		CredsFile:      writeCreds(t),
		ConnectTimeout: testConnectTimeout,
		Instance:       instanceOf(user),
		WriteProbe:     probeEnforce,
		APIPrefix:      natsjs.LocalAPIPrefix,
		InboxPrefix:    natsjs.RoleInboxPrefix(user),
		Mode:           natsjs.VerifyProvisioned,
	}
}

func provisionedNATS(t *testing.T) *natsjstest.Cluster {
	t.Helper()
	return startProvisioned(t, singleNATSNode, processorEnvironment(t, nil))
}
