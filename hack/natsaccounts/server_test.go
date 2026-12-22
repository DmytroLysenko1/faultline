package main

import (
	stdcmp "cmp"
	"context"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"flag"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/manifesttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	singleNode     = 1
	threeNodes     = 3
	connectTimeout = 2 * time.Second
	reload         = 15 * time.Second
	retryEvery     = 2 * time.Second
	checkTime      = 2 * time.Second
	rereadTime     = 5 * time.Second
	testTenant     = "acme"
	provisioned    = "PROVISIONED"
)

const (
	shippedConfPath     = "../../deploy/dev/skeleton/nats.conf"
	shippedManifestPath = "../../deploy/dev/skeleton/nats.yaml"
	configFlag          = "--config"
	mountedConf         = "/etc/nats/nats.conf"
	mountedCert         = "/etc/nats/tls/tls.crt"
	mountedKey          = "/etc/nats/tls/tls.key"
	certificateName     = "shipped server"
	sentinelSetting     = "\ndefault_sentinel: "
	clientPort          = "client"
	httpsMonitor        = "https monitor"
)

var errGuardOpen = errors.New("a guard is open or unanswered")

func startTrusting(t *testing.T, nodes int, args ...string) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, nodes, func(options *server.Options) {
		loaded := serverOptions(t, args)
		takeFromTheTestBed(loaded, options)
		*options = *loaded
	})
}

func serverOptions(t *testing.T, args []string) *server.Options {
	t.Helper()
	printsOnly := func() {
		t.Fatalf("nats-server %v prints and exits", args)
	}
	flags := flag.NewFlagSet(t.Name(), flag.ContinueOnError)
	options, err := server.ConfigureOptions(flags, args, printsOnly, printsOnly, printsOnly)
	if err != nil {
		t.Fatalf("nats-server %v: %v", args, err)
	}
	return options
}

func takeFromTheTestBed(loaded, bed *server.Options) {
	loaded.Host = bed.Host
	loaded.Port = bed.Port
	loaded.ServerName = bed.ServerName
	loaded.JetStream = bed.JetStream
	loaded.StoreDir = bed.StoreDir
	loaded.MaxPayload = stdcmp.Or(loaded.MaxPayload, bed.MaxPayload)
	loaded.HTTPSPort = randomPort(loaded.HTTPSPort)
	loaded.NoSigs = bed.NoSigs
	loaded.NoLog = bed.NoLog
	loaded.Cluster = bed.Cluster
	loaded.Routes = bed.Routes
}

func randomPort(port int) int {
	if port == 0 {
		return 0
	}
	return server.RANDOM_PORT
}

func dialAs(t *testing.T, cluster *natsjstest.Cluster, dir, name string) *natsjs.Conn {
	t.Helper()
	return natsunittest.Dial(t, optionsAs(cluster, dir, name))
}

func optionsAs(cluster *natsjstest.Cluster, dir, name string) *natsjs.ConnOptions {
	return &natsjs.ConnOptions{
		URLs:           cluster.URLs(),
		CredsFile:      filepath.Join(dir, name+credsExtension),
		Name:           name,
		ConnectTimeout: connectTimeout,
		Clock:          wallclock.System{},
		InboxPrefix:    natsjs.RoleInboxPrefix(name),
	}
}

func TestTheGeneratedAccountsHoldOnAServer(t *testing.T) {
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(nodesName(nodes), func(t *testing.T) {
			dir := generated(t).dir
			cluster := startTrusting(t, nodes, configFlag, filepath.Join(dir, confFile))
			home := dialAs(t, cluster, dir, rights.TokensName)
			if err := tokens.CreateBucket(t.Context(), home, nodes); err != nil {
				t.Fatalf("CreateBucket as %s: %v", rights.TokensName, err)
			}
			registerGrant(t, home)

			for _, role := range rights.Roles() {
				conn := dialAs(t, cluster, dir, role)
				assertEveryGuardDenied(t, role, allLinks(conn), rightstest.UserGuards(t, role))
				assertTheGrantIsRead(t, role, conn)
			}
			provisioner := dialAs(t, cluster, dir, rights.ProvisionerName)
			assertEveryGuardDenied(t, rights.ProvisionerName, []*natsjs.Link{provisioner.Control}, rightstest.UserGuards(t, rights.ProvisionerName))
			assertEveryGuardDenied(t, rights.TokensName, []*natsjs.Link{home.Control}, rightstest.UserGuards(t, rights.TokensName))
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

type shippedServer struct {
	conf   string
	args   []string
	caFile string
}

type shippedManifest struct {
	Spec struct {
		Template struct {
			Spec struct {
				Containers []shippedContainer `yaml:"containers"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

type shippedContainer struct {
	Command []string `yaml:"command"`
	Args    []string `yaml:"args"`
}

func shippedArgs(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(shippedManifestPath)
	if err != nil {
		t.Fatalf("read the shipped manifest: %v", err)
	}
	var containers []shippedContainer
	for _, document := range manifesttest.Decode[shippedManifest](t, shippedManifestPath, raw) {
		containers = append(containers, document.Spec.Template.Spec.Containers...)
	}
	if len(containers) != 1 {
		t.Fatalf("%s runs %d containers, want 1", shippedManifestPath, len(containers))
	}
	return slices.Concat(containers[0].Command, containers[0].Args)
}

func shipped(t *testing.T, accountsDir string) shippedServer {
	t.Helper()
	conf, err := os.ReadFile(shippedConfPath)
	if err != nil {
		t.Fatalf("read the shipped conf: %v", err)
	}
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, certificateName, x509.ExtKeyUsageServerAuth)
	local := strings.NewReplacer(
		mountedCert, strconv.Quote(issued.CertFile),
		mountedKey, strconv.Quote(issued.KeyFile),
	).Replace(string(conf))
	path := filepath.Join(filepath.Dir(accountsDir), filepath.Base(shippedConfPath))
	args := shippedArgs(t)
	for i, arg := range args {
		args[i] = strings.ReplaceAll(arg, mountedConf, path)
	}
	return shippedServer{
		conf:   filetest.WriteAt(t, path, []byte(local)),
		args:   args,
		caFile: authority.CAFile,
	}
}

func (s shippedServer) addSentinel(t *testing.T, token string) {
	t.Helper()
	conf, err := os.ReadFile(s.conf)
	if err != nil {
		t.Fatalf("read %s: %v", s.conf, err)
	}
	filetest.WriteAt(t, s.conf, append(conf, sentinelSetting+token...))
}

func (s shippedServer) dialWithoutIdentity(t *testing.T) error {
	t.Helper()
	cluster := startTrusting(t, singleNode, s.args...)
	conn, err := nats.Connect(cluster.URLs()[0], nats.RootCAs(s.caFile), nats.Timeout(connectTimeout))
	if err != nil {
		return err
	}
	conn.Close()
	return nil
}

func TestTheShippedServerAdmitsEveryGeneratedUser(t *testing.T) {
	dir := generated(t).dir
	site := shipped(t, dir)
	cluster := startTrusting(t, singleNode, site.args...)
	for _, name := range userNames() {
		t.Run(name, func(t *testing.T) {
			options := optionsAs(cluster, dir, name)
			options.TLSCAFile = site.caFile
			conn, err := natsjs.DialChecked(t.Context(), natsunittest.Settings(t, options), rightstest.UserGuards(t, name))
			if err != nil {
				t.Fatalf("DialChecked: %v", err)
			}
			natsunittest.Close(t, conn)
		})
	}
}

func TestTheShippedServerRefusesADialWithoutAnIdentity(t *testing.T) {
	err := shipped(t, generated(t).dir).dialWithoutIdentity(t)
	if !errors.Is(err, nats.ErrAuthorization) {
		t.Errorf("a dial without an identity = %v, want %v", err, nats.ErrAuthorization)
	}
}

func TestTheShippedServerListensOnlyForClientsAndTheMonitor(t *testing.T) {
	options := serverOptions(t, shipped(t, generated(t).dir).args)
	if diff := cmp.Diff([]string{clientPort, httpsMonitor}, listeners(options)); diff != "" {
		t.Errorf("open listeners (-want +got):\n%s", diff)
	}
}

func TestTheShippedServerTrustsOneOperator(t *testing.T) {
	options := serverOptions(t, shipped(t, generated(t).dir).args)
	if got := len(options.TrustedOperators); got != 1 {
		t.Errorf("the server trusts %d operators, want 1", got)
	}
	if got := len(options.TrustedKeys); got != 0 {
		t.Errorf("the server trusts %d keys beside the operator, want 0", got)
	}
}

func TestTheShippedServerJoinsNoOtherServer(t *testing.T) {
	options := serverOptions(t, shipped(t, generated(t).dir).args)
	if got := len(options.LeafNode.Remotes); got != 0 {
		t.Errorf("the server joins %d leafnode remotes, want 0", got)
	}
}

func listeners(options *server.Options) []string {
	ports := map[string]int{
		clientPort:     options.Port,
		httpsMonitor:   options.HTTPSPort,
		"http monitor": options.HTTPPort,
		"websocket":    options.Websocket.Port,
		"leafnodes":    options.LeafNode.Port,
		"mqtt":         options.MQTT.Port,
		"cluster":      options.Cluster.Port,
		"gateway":      options.Gateway.Port,
		"profiler":     options.ProfPort,
	}
	maps.DeleteFunc(ports, func(_ string, port int) bool {
		return port == 0
	})
	return slices.Sorted(maps.Keys(ports))
}

func TestATokenWithoutAKeyOpensNoAccount(t *testing.T) {
	for _, name := range []string{systemAccount, appAccount, tokensAccount} {
		t.Run(name, func(t *testing.T) {
			set, err := newAccounts()
			if err != nil {
				t.Fatalf("newAccounts: %v", err)
			}
			target := map[string]*account{
				systemAccount: set.system,
				appAccount:    set.app,
				tokensAccount: set.tokens,
			}[name]
			token := bearerToken(t, target)
			if err := dialOnSentinel(t, set, token); !errors.Is(err, nats.ErrAuthorization) {
				t.Errorf("a token without a key = %v, want %v", err, nats.ErrAuthorization)
			}
			target.claims.Limits.DisallowBearer = false
			if err := dialOnSentinel(t, set, token); err != nil {
				t.Errorf("the same token once the limit is lifted = %v, want admitted", err)
			}
		})
	}
}

func dialOnSentinel(t *testing.T, set *accounts, token string) error {
	t.Helper()
	dir := filepath.Join(t.TempDir(), outputDir)
	if err := writeConf(dir, set); err != nil {
		t.Fatalf("writeConf: %v", err)
	}
	site := shipped(t, dir)
	site.addSentinel(t, token)
	return site.dialWithoutIdentity(t)
}

func bearerToken(t *testing.T, signer *account) string {
	t.Helper()
	_, public, err := newKeys(nkeys.CreateUser, "bearer")
	if err != nil {
		t.Fatalf("newKeys: %v", err)
	}
	claims := jwt.NewUserClaims(public)
	claims.BearerToken = true
	token, err := claims.Encode(signer.keys)
	if err != nil {
		t.Fatalf("encode the bearer token: %v", err)
	}
	return token
}
