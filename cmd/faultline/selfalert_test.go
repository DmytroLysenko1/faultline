package main

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	alertWithin     = 3 * time.Minute
	smallStream     = 20 * size.MiB
	fillingMessages = 18
)

func (l *processorLife) alerts(t *testing.T, event, state string) {
	t.Helper()
	if !l.poll(t, event+" "+state, alertWithin, logtest.LineWith(t, l.logs, event, "state", state)) {
		t.Fatalf("%s was not %s within %v:\n%s", event, state, alertWithin, l.tail())
	}
}

func (l *processorLife) lastAlerts(t *testing.T, events ...string) map[string]any {
	t.Helper()
	return logtest.PickedValues(lastAlertStates(t, l.logs), events...)
}

func lastAlertStates(t *testing.T, logs *logtest.Buffer) map[string]any {
	t.Helper()
	reports := logs.All(t, rolestack.EventPipelineStats)
	if len(reports) == 0 {
		return nil
	}
	states, _ := reports[len(reports)-1]["alerts"].(map[string]any)
	return states
}

func TestADeletedStreamKeepsTheFillAlert(t *testing.T) {
	stressOnly(t)
	t.Parallel()
	world := newKillWorld(t, false)
	ingester := startRole(t, commandIngester, world.ingesterValues(t))
	ingester.serving(t)
	url := world.cluster.URLs()[0]
	natsjstest.EditStream(t, url, world.stream, func(config *jetstream.StreamConfig) {
		config.MaxBytes = smallStream
	})
	js := natsjstest.JetStream(t, url)
	for range fillingMessages {
		if _, err := js.Publish(t.Context(), world.topology(t).Subject(0), make([]byte, size.MiB)); err != nil {
			t.Fatalf("fill the stream: %v", err)
		}
	}
	ingester.alerts(t, selfalert.StreamNearFull, alertRaised)

	natsjstest.DropStream(t, url, world.stream)
	ingester.alerts(t, selfalert.NATSStateUnread, alertRaised)

	difftest.Assert(t, "states while the stream is gone", map[string]any{
		selfalert.StreamNearFull:  alertRaised,
		selfalert.NATSStateUnread: alertRaised,
	}, ingester.lastAlerts(t, selfalert.StreamNearFull, selfalert.NATSStateUnread))
	logtest.AssertNoLine(t, ingester.logs, rolestack.EventComponentExit)
	ingester.stop(t)
}

func TestAStalledDeadLetterRaisesTheLag(t *testing.T) {
	stressOnly(t)
	t.Parallel()
	world := newKillWorld(t, true)
	processor := world.start(t)
	processor.serving(t)
	world.proxy.Silence("dlq.")
	js := natsjstest.JetStream(t, world.cluster.URLs()[0])
	if _, err := js.Publish(t.Context(), world.topology(t).Subject(0), []byte("no record")); err != nil {
		t.Fatalf("publish a broken record: %v", err)
	}

	processor.alerts(t, selfalert.FeedLagHigh, alertRaised)

	world.proxy.Intercept(nil)
	processor.alerts(t, selfalert.FeedLagHigh, alertCleared)
	difftest.Assert(t, "poison records after the answer", map[string]any{
		selfalert.PoisonRecords: alertRaised,
	}, processor.lastAlerts(t, selfalert.PoisonRecords))
	processor.stop(t)
}
