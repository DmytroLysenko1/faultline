package natsjstest

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	MaxPayload   = 8 << 20
	readyTimeout = 10 * time.Second
	leaderPoll   = 20 * time.Millisecond
	ClusterName  = "test"
	anyPort      = -1
	nodeFormat   = "n%d"
	routeScheme  = "nats-route"

	nodesWithoutTwoQuorums = 3
)

var (
	errStartFailed   = errors.New("nats server stopped during start")
	errNoMetaLeader  = errors.New("no running server leads the metadata group")
	errCountDiffers  = errors.New("the metadata leader does not count as many nodes as run")
	errNodeBehind    = errors.New("a node has not caught up with the metadata leader")
	errJetStreamDown = errors.New("JetStream is not enabled")
)

type Cluster struct {
	tb         testing.TB
	Servers    []*server.Server
	options    []*server.Options
	logs       []*fatalLog
	inspectors []inspector
}

func Start(tb testing.TB, nodes int, configure ...func(*server.Options)) *Cluster {
	tb.Helper()
	cluster := &Cluster{
		tb: tb,
	}
	store := tb.TempDir()
	tb.Cleanup(cluster.stopAll)
	for node := range nodes {
		if node >= nodesWithoutTwoQuorums {
			cluster.AwaitLeader()
		}
		options := cluster.memberOptions(store, node, nodes, configure)
		if nodes > 1 {
			cluster.inspectWith(options)
		}
		cluster.launch(node, options)
		cluster.awaitReady(node)
	}
	cluster.AwaitLeader()
	cluster.awaitEveryAnswer()
	return cluster
}

func (c *Cluster) memberOptions(
	store string,
	node, nodes int,
	configure []func(*server.Options),
) *server.Options {
	options := nodeOptions(store, node)
	if nodes > 1 {
		joinCluster(options, c.seedRoute())
	}
	return configured(options, configure)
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

func NodeName(node int) string {
	return fmt.Sprintf(nodeFormat, node)
}

func nodeOptions(store string, node int) *server.Options {
	return &server.Options{
		Host:       porttest.LoopbackHost,
		Port:       anyPort,
		ServerName: NodeName(node),
		JetStream:  true,
		StoreDir:   store + "/" + NodeName(node),
		MaxPayload: MaxPayload,
		NoSigs:     true,
		NoLog:      true,
	}
}

func joinCluster(options *server.Options, route string) {
	options.Cluster = server.ClusterOpts{
		Name: ClusterName,
		Host: porttest.LoopbackHost,
		Port: anyPort,
	}
	options.Routes = []*url.URL{
		{
			Scheme: routeScheme,
			Host:   route,
		},
	}
}

func (c *Cluster) seedRoute() string {
	if len(c.options) == 0 {
		return porttest.Refused
	}
	return net.JoinHostPort(porttest.LoopbackHost, strconv.Itoa(c.options[0].Cluster.Port))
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
	waittest.SettleEvery(c.tb, "a JetStream metadata leader of every node", SettleWithin, leaderPoll, c.leaderOfEveryNode)
}

func (c *Cluster) awaitReady(node int) {
	c.tb.Helper()
	if err := c.ready(node); err != nil {
		c.tb.Fatalf("nats server %d: %v", node, err)
	}
}

func (c *Cluster) ready(node int) error {
	c.tb.Helper()
	log := c.logs[node]
	what := fmt.Sprintf("nats server %d ready or stopped", node)
	waittest.EventuallyEvery(c.tb, what, readyTimeout, leaderPoll, func() bool {
		return log.stopped() || c.Servers[node].ReadyForConnections(leaderPoll)
	})
	if log.stopped() {
		return fmt.Errorf("%w: %s", errStartFailed, log.reason())
	}
	return nil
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

func (c *Cluster) leaderOfEveryNode() error {
	if len(c.Servers) == 1 {
		return jetStreamRuns(c.Servers[0])
	}
	position := slices.IndexFunc(c.Servers, leadsMetadata)
	if position < 0 {
		return errNoMetaLeader
	}
	leader := c.Servers[position]
	counted := slices.Sorted(slices.Values(leader.JetStreamClusterPeers()))
	if running := c.running(); len(counted) != running {
		return fmt.Errorf("%w: %s counts %v, %d running", errCountDiffers, leader.Name(), counted, running)
	}
	if behind := slices.IndexFunc(c.Servers, lagsBehind); behind >= 0 {
		return fmt.Errorf("%w: %s", errNodeBehind, c.Servers[behind].Name())
	}
	return nil
}

func jetStreamRuns(single *server.Server) error {
	if !single.JetStreamEnabled() {
		return errJetStreamDown
	}
	return nil
}

func leadsMetadata(node *server.Server) bool {
	return up(node) && node.JetStreamIsLeader()
}

func lagsBehind(node *server.Server) bool {
	return up(node) && !node.JetStreamIsCurrent()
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

func (l *fatalLog) stopped() bool {
	select {
	case <-l.failed:
		return true
	default:
		return false
	}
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

func NodeOf(tb testing.TB, host string) int {
	tb.Helper()
	var node int
	if _, err := fmt.Sscanf(host, nodeFormat, &node); err != nil {
		tb.Fatalf("%q is not a test node: %v", host, err)
	}
	return node
}
