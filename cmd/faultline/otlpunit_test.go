package main

import (
	"context"
	"net"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal/natsjournaltest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type acceptingPublisher struct{}

func (acceptingPublisher) Publish(context.Context, uint16, []byte, string) (bool, error) {
	return false, nil
}

type openedJournal struct {
	journal *journal.Journal
}

func (o openedJournal) Opened() *journal.Journal {
	return o.journal
}

func acceptingJournal(t *testing.T) openedJournal {
	t.Helper()
	return openedJournal{
		journal: natsjournaltest.Open(t, acceptingPublisher{}, testJournalOptions()),
	}
}

func TestTheOTLPLayerRefusesToStartBeforeTheTokenDirectory(t *testing.T) {
	logs := &logtest.Buffer{}
	address := porttest.Free(t)
	current := layerOf(t)(otlpLayer(&Config{
		OTLPAddr: address,
	}, testIngest(), acceptingJournal(t).Opened, &tokensunit.Guard{}, clock.System{}, logtest.Logger(logs)))

	running := rolestacktest.Run(t, logs, current)

	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)
	difftest.Assert(t, "stage", "otlp/tap", logs.Event(t, rolestack.EventStartFailed)["stage"])
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), porttest.Network, address)
	if err != nil {
		t.Fatalf("the refused layer holds its port: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}
