package natsjstest

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

const (
	MaxPayload    = 8 << 20
	readyTimeout  = 10 * time.Second
	leaderPoll    = 20 * time.Millisecond
	clusterName   = "test"
	localHost     = "127.0.0.1"
	anyPort       = -1
	nodeFormat    = "n%d"
	routeScheme   = "nats-route"
	startAttempts = 3
	attemptFormat = "%s/attempt%d"
)

var (
	errRoutePortTaken = errors.New("route port taken by another process")
	errStartFailed    = errors.New("nats server stopped during start")
	errNotReady       = errors.New("nats server not ready")
)

type Cluster struct {
	tb      testing.TB
	Servers []*server.Server
	options []*server.Options
	logs    []*fatalLog
}

func Start(tb testing.TB, nodes int, configure ...func(*server.Options)) *Cluster {
	tb.Helper()
	cluster := &Cluster{
		tb: tb,
	}
	store := tb.TempDir()
	tb.Cleanup(cluster.stopAll)
	for attempt := range startAttempts {
		err := cluster.boot(fmt.Sprintf(attemptFormat, store, attempt), nodes, configure)
		if err == nil {
			cluster.AwaitLeader()
			return cluster
		}
		if !errors.Is(err, errRoutePortTaken) {
			tb.Fatalf("start nats: %v", err)
		}
		cluster.reset()
	}
	tb.Fatalf("start nats: %v in %d attempts", errRoutePortTaken, startAttempts)
	return nil
}

func (c *Cluster) boot(store string, nodes int, configure []func(*server.Options)) error {
	c.tb.Helper()
	ports := clusterPorts(c.tb, nodes)
	for node := range nodes {
		c.launch(node, configured(nodeOptions(store, node, ports), configure))
	}
	for node := range nodes {
		if err := c.ready(node); err != nil {
			return fmt.Errorf("node %d: %w", node, err)
		}
	}
	return nil
}

func configured(options *server.Options, configure []func(*server.Options)) *server.Options {
	for _, change := range configure {
		change(options)
	}
	return options
}

func (c *Cluster) launch(node int, options *server.Options) {
	c.options = append(c.options, options)
	c.Servers = append(c.Servers, nil)
	c.logs = append(c.logs, nil)
	c.run(node)
}

func (c *Cluster) reset() {
	c.stopAll()
	c.Servers = nil
	c.options = nil
	c.logs = nil
}

func nodeOptions(store string, node int, ports []int) *server.Options {
	options := &server.Options{
		Host:       localHost,
		Port:       anyPort,
		ServerName: fmt.Sprintf(nodeFormat, node),
		JetStream:  true,
		StoreDir:   fmt.Sprintf("%s/"+nodeFormat, store, node),
		MaxPayload: MaxPayload,
		NoSigs:     true,
		NoLog:      true,
	}
	if len(ports) > 1 {
		options.Cluster = server.ClusterOpts{Name: clusterName, Host: localHost, Port: ports[node]}
		options.Routes = routesTo(ports, node)
	}
	return options
}

func clusterPorts(tb testing.TB, nodes int) []int {
	tb.Helper()
	ports := make([]int, nodes)
	for node := range nodes {
		listener, err := new(net.ListenConfig).Listen(tb.Context(), "tcp", net.JoinHostPort(localHost, "0"))
		if err != nil {
			tb.Fatalf("reserve a route port: %v", err)
		}
		ports[node] = listener.Addr().(*net.TCPAddr).Port
		if err := listener.Close(); err != nil {
			tb.Fatalf("release the route port: %v", err)
		}
	}
	return ports
}

func routesTo(ports []int, node int) []*url.URL {
	var routes []*url.URL
	for other, port := range ports {
		if other != node {
			routes = append(routes, &url.URL{Scheme: routeScheme, Host: net.JoinHostPort(localHost, strconv.Itoa(port))})
		}
	}
	return routes
}

func (c *Cluster) URLs() []string {
	var urls []string
	for _, running := range c.Servers {
		if up(running) {
			urls = append(urls, running.ClientURL())
		}
	}
	return urls
}

func (c *Cluster) Stop(node int) {
	c.tb.Helper()
	c.Servers[node].Shutdown()
	c.Servers[node].WaitForShutdown()
}

func (c *Cluster) Restart(node int) {
	c.tb.Helper()
	c.run(node)
	c.awaitReady(node)
}

func (c *Cluster) AwaitLeader() {
	c.tb.Helper()
	c.await("a JetStream metadata leader", c.hasLeader)
}

func (c *Cluster) await(what string, condition func() bool) {
	c.tb.Helper()
	deadline := time.Now().Add(readyTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			c.tb.Fatalf("no %s after %s", what, readyTimeout)
		}
		time.Sleep(leaderPoll)
	}
}

func (c *Cluster) awaitReady(node int) {
	c.tb.Helper()
	if err := c.ready(node); err != nil {
		c.tb.Fatalf("nats server %d: %v", node, err)
	}
}

func (c *Cluster) ready(node int) error {
	deadline := time.Now().Add(readyTimeout)
	for !c.Servers[node].ReadyForConnections(leaderPoll) {
		select {
		case <-c.logs[node].failed:
			return c.startFailure(node)
		default:
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w after %s", errNotReady, readyTimeout)
		}
	}
	return nil
}

func (c *Cluster) startFailure(node int) error {
	port := c.options[node].Cluster.Port
	if port > 0 && c.taken(port) {
		return fmt.Errorf("%w: %d", errRoutePortTaken, port)
	}
	return fmt.Errorf("%w: %s", errStartFailed, c.logs[node].reason())
}

func (c *Cluster) taken(port int) bool {
	listener, err := new(net.ListenConfig).Listen(c.tb.Context(), "tcp", net.JoinHostPort(localHost, strconv.Itoa(port)))
	if err != nil {
		return true
	}
	return listener.Close() != nil
}

func (c *Cluster) run(node int) {
	c.tb.Helper()
	options := c.options[node]
	started, err := server.NewServer(options)
	if err != nil {
		c.tb.Fatalf("nats server %d: %v", node, err)
	}
	log := newFatalLog()
	started.SetLogger(log, false, false)
	go started.Start()
	c.Servers[node] = started
	c.logs[node] = log
}

func (c *Cluster) hasLeader() bool {
	if len(c.Servers) == 1 {
		return c.Servers[0].JetStreamEnabled()
	}
	for _, running := range c.Servers {
		if up(running) && running.JetStreamIsLeader() {
			return len(running.JetStreamClusterPeers()) == c.running()
		}
	}
	return false
}

func (c *Cluster) running() int {
	count := 0
	for _, running := range c.Servers {
		if up(running) {
			count++
		}
	}
	return count
}

func (c *Cluster) stopAll() {
	for _, created := range c.Servers {
		if created != nil {
			created.Shutdown()
			created.WaitForShutdown()
		}
	}
}

func up(running *server.Server) bool {
	return running != nil && running.Running()
}

type Held struct{}

func (Held) Valid() bool {
	return true
}

type fatalLog struct {
	mu      sync.Mutex
	message string
	failed  chan struct{}
}

func newFatalLog() *fatalLog {
	return &fatalLog{
		failed: make(chan struct{}),
	}
}

func (l *fatalLog) Fatalf(format string, v ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.failed:
		return
	default:
	}
	l.message = fmt.Sprintf(format, v...)
	close(l.failed)
}

func (l *fatalLog) reason() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.message
}

func (*fatalLog) Noticef(string, ...any) {}

func (*fatalLog) Warnf(string, ...any) {}

func (*fatalLog) Errorf(string, ...any) {}

func (*fatalLog) Debugf(string, ...any) {}

func (*fatalLog) Tracef(string, ...any) {}
