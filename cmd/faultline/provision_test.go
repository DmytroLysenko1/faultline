package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	provisionArg         = "provision"
	streamsNotReadyEvent = "nats.streams_not_ready"
	provisionerInstance  = "provisioner"
)

type provisionRun struct {
	Code   int
	Stderr string
}

func provisionWithValues(values map[string]string) provisionRun {
	stderr := &logtest.Buffer{}
	code := realMain(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   stderr,
		Hostname: podHostname,
	})
	return provisionRun{
		Code:   code,
		Stderr: stderr.String(),
	}
}

func provisionerValues(t *testing.T, url string, extra map[string]string) map[string]string {
	t.Helper()
	return credsValues(t, url, provisionerInstance, extra)
}

func TestProvisionWithAnInboxPrefixTheCredsDoNotAllowExitsWithTwo(t *testing.T) {
	url := rightstest.StartOpened(t, nil).URLs()[0]
	logs := &logtest.Buffer{}
	values := credsValues(t, url, rights.ProvisionerName, nil)
	values[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(rights.ProcessorName)

	code := provisionCommand(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   logs,
		Hostname: podHostname,
	})

	if code != exitConfig {
		t.Errorf("exit = %d, want %d:\n%s", code, exitConfig, logs.String())
	}
	difftest.Assert(t, "denials", []map[string]any{
		{
			"level":  "ERROR",
			"link":   "control",
			"prefix": "_INBOX.processor",
			"hint": "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
				"take the value from the generator output",
		},
	}, logtest.Picked(logs.All(t, "nats.inbox_prefix_denied"), "level", "link", "prefix", "hint"))
}

const wantProvisionHint = "run faultline provision"

func roleValues(t *testing.T, url string) map[string]string {
	t.Helper()
	return credsValues(t, url, rights.ProcessorName, nil)
}

func TestAnIngesterWithCredsWaitsWithTheProvisionHint(t *testing.T) {
	url := startNATS(t, singleNATSNode).URLs()[0]
	setup, err := loadProcessor(processOf(roleValues(t, url)), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := testJournalOptions()
	options.Topology = setup.Partition.Streams
	conn, conns := connsOf(t)(connLayer(
		&setup.NATS,
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		life,
		logtest.Logger(logs),
	))
	published, _ := journalLayer(conns, options, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn, published},
	}, life, logtest.Logger(logs)), notify.Context)

	waiting := logtest.LineWith(t, logs, streamsNotReadyEvent, "hint", wantProvisionHint)
	waittest.Eventually(t, "waiting with the provision hint", waiting)
	provisioned(t, provisionerValues(t, url, nil))
	waittest.Eventually(t, "serving after provision", life.Served)
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}
