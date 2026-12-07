package feed_test

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	pullSubjectPrefix   = "$JS.API.CONSUMER.MSG.NEXT."
	subjectSeparator    = "."
	fiveSecondHeartbeat = `"idle_heartbeat":5000000000`
)

type pulls struct {
	mu        sync.Mutex
	consumers []string
	bodies    [][]byte
}

func (p *pulls) seen(f *natsjstest.Frame) {
	if !strings.HasPrefix(f.Subject, pullSubjectPrefix) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.consumers = append(p.consumers, f.Subject[strings.LastIndex(f.Subject, subjectSeparator)+1:])
	p.bodies = append(p.bodies, bytes.Clone(f.Payload))
}

func (p *pulls) last() (string, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.consumers) == 0 {
		return "", 0
	}
	return p.consumers[len(p.consumers)-1], len(p.consumers)
}

func (p *pulls) withoutHeartbeat() [][]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	var missing [][]byte
	for _, body := range p.bodies {
		if !bytes.Contains(body, []byte(fiveSecondHeartbeat)) {
			missing = append(missing, body)
		}
	}
	return missing
}

func TestEveryPullAsksForAHeartbeatEvenAfterTheConsumerIsRecreated(t *testing.T) {
	l := startLive(t, singleNode, oneReplica)
	proxy := natsjstest.StartProxy(t, l.cluster.URLs()[0])
	seen := &pulls{}
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		seen.seen(f)
		return natsjstest.Forward()
	})
	behind := dialAt(t, proxy.URL())
	opened, err := feed.Open(t.Context(), behind, newHeldLease(), feed.Start{}, optionsOf(l.topology))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { shut(t, opened) })

	settled(t, "a first pull", func() bool { _, count := seen.last(); return count > 0 })
	first, _ := seen.last()
	if err := l.raw.DeleteConsumer(t.Context(), l.stream(), first); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}
	settled(t, "a pull of the recreated consumer", func() bool { name, _ := seen.last(); return name != first })

	if missing := seen.withoutHeartbeat(); len(missing) != 0 {
		t.Errorf("pulls without %s: %q", fiveSecondHeartbeat, missing)
	}
}

func dialAt(t *testing.T, url string) *natsjs.Conn {
	t.Helper()
	conn := natsunittest.Dial(t, &natsjs.ConnOptions{
		URLs:           []string{url},
		CredsFile:      natsjstest.WriteCreds(t),
		Name:           "feed-test",
		ConnectTimeout: connectTimeout,
		Clock:          clock.System{},
	})
	return conn
}
