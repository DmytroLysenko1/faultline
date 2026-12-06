package main

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	singleNode     = 1
	threeNodes     = 3
	connectTimeout = 2 * time.Second
	closeTimeout   = 5 * time.Second
	reload         = 15 * time.Second
	retryEvery     = 2 * time.Second
	checkTime      = 2 * time.Second
	rereadTime     = 5 * time.Second
	testTenant     = "acme"
	provisioned    = "PROVISIONED"
)

var errGuardOpen = errors.New("a guard is open or unanswered")

func startTrusting(t *testing.T, nodes int, conf string) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, nodes, func(options *server.Options) {
		loaded, err := server.ProcessConfigFile(conf)
		if err != nil {
			t.Fatalf("ProcessConfigFile: %v", err)
		}
		loaded.Host = options.Host
		loaded.Port = options.Port
		loaded.ServerName = options.ServerName
		loaded.JetStream = options.JetStream
		loaded.StoreDir = options.StoreDir
		loaded.MaxPayload = options.MaxPayload
		loaded.NoSigs = options.NoSigs
		loaded.NoLog = options.NoLog
		loaded.Cluster = options.Cluster
		loaded.Routes = options.Routes
		*options = *loaded
	})
}

func dialAs(t *testing.T, cluster *natsjstest.Cluster, dir, name string) *natsjs.Conn {
	t.Helper()
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, &natsjs.ConnOptions{
		URLs:           cluster.URLs(),
		CredsFile:      filepath.Join(dir, name+credsExtension),
		Name:           name,
		ConnectTimeout: connectTimeout,
		Clock:          wallclock.System{},
		InboxPrefix:    natsjs.RoleInboxPrefix(name),
	}))
	if err != nil {
		t.Fatalf("Dial %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), closeTimeout)
		defer cancel()
		if err := conn.Close(ctx); err != nil {
			t.Errorf("Close %s: %v", name, err)
		}
	})
	return conn
}

func TestTheGeneratedAccountsHoldOnAServer(t *testing.T) {
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(nodesName(nodes), func(t *testing.T) {
			dir := generated(t).dir
			cluster := startTrusting(t, nodes, filepath.Join(dir, confFile))
			home := dialAs(t, cluster, dir, rights.TokensName)
			if err := tokens.CreateBucket(t.Context(), home, nodes); err != nil {
				t.Fatalf("CreateBucket as %s: %v", rights.TokensName, err)
			}
			registerGrant(t, home)

			for _, role := range rights.Roles() {
				conn := dialAs(t, cluster, dir, role)
				assertEveryGuardDenied(t, role, allLinks(conn), roleGuards(t, role))
				assertTheGrantIsRead(t, role, conn)
			}
			provisioner := dialAs(t, cluster, dir, rights.ProvisionerName)
			assertEveryGuardDenied(t, rights.ProvisionerName, []*natsjs.Link{provisioner.Control}, rights.ProvisionerGuards)
			assertEveryGuardDenied(t, rights.TokensName, []*natsjs.Link{home.Control}, rights.TokensGuards)
			assertTheProvisionerCreates(t, provisioner, nodes)
		})
	}
}

func registerGrant(t *testing.T, home *natsjs.Conn) {
	t.Helper()
	_, grant, err := credential.Generate(rand.Reader, testTenant, time.Now())
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	store, err := tokens.OpenStore(t.Context(), home, wallclock.System{})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	if err := store.Register(t.Context(), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
}

func roleGuards(t *testing.T, role string) func(natsjs.ProbeScope) []natsjs.ProbeTarget {
	t.Helper()
	guards, err := rights.RoleGuards(role)
	if err != nil {
		t.Fatalf("RoleGuards(%q): %v", role, err)
	}
	return guards
}

func allLinks(conn *natsjs.Conn) []*natsjs.Link {
	return []*natsjs.Link{conn.Publish, conn.Feed, conn.Control}
}

func assertEveryGuardDenied(
	t *testing.T,
	user string,
	links []*natsjs.Link,
	guards func(natsjs.ProbeScope) []natsjs.ProbeTarget,
) {
	t.Helper()
	for _, link := range links {
		var last natsjs.WriteProbe
		natsjstest.Eventually(t, user+" denied every guard", func(ctx context.Context) error {
			probe, err := natsjs.ProbeLink(ctx, link, guards)
			last = probe
			if err != nil || len(probe.Open)+len(probe.Unresolved) > 0 {
				return errors.Join(errGuardOpen, err)
			}
			return nil
		})
		if diff := cmp.Diff(natsjs.WriteProbe{}, last); diff != "" {
			t.Errorf("%s probe (-want +got):\n%s", user, diff)
		}
	}
}

func assertTheGrantIsRead(t *testing.T, role string, conn *natsjs.Conn) {
	t.Helper()
	directory, err := tokens.OpenDirectory(t.Context(), conn, &tokens.DirectoryOptions{
		ReloadInterval: reload,
		RetryEvery:     retryEvery,
		CheckTime:      checkTime,
		RereadTime:     rereadTime,
		Clock:          wallclock.System{},
		APIPrefix:      tokens.IsolatedAPIPrefix,
	})
	if err != nil {
		t.Fatalf("OpenDirectory as %s: %v", role, err)
	}
	if got := len(directory.Snapshot(t.Context()).Grants); got != 1 {
		t.Errorf("%s reads %d grants, want 1", role, got)
	}
}

func assertTheProvisionerCreates(t *testing.T, conn *natsjs.Conn, replicas int) {
	t.Helper()
	js, err := jetstream.New(conn.Control.NATS)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     provisioned,
		Subjects: []string{provisioned + ".>"},
		Replicas: replicas,
	})
	if err != nil {
		t.Errorf("CreateStream as %s: %v", rights.ProvisionerName, err)
	}
}

func nodesName(nodes int) string {
	return map[int]string{
		singleNode: "one node",
		threeNodes: "three nodes",
	}[nodes]
}
