package main

import (
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	provisionArg         = "provision"
	streamsNotReadyEvent = "nats.streams_not_ready"
	provisionerInstance  = "provisioner"
	devFileStore         = 5_000_000_000
)

type provisionRun struct {
	Code   int
	Stderr string
}

func provisionWithValues(values map[string]string) provisionRun {
	stderr := &logtest.Buffer{}
	code := realMain(&process{
		Notify:    signaltest.NewNotify().Context,
		Args:      []string{provisionArg},
		Lookup:    environment(values),
		ReadBuild: noBuildRecord,
		Stderr:    stderr,
		Hostname:  podHostname,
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
	values := credsValues(t, url, rights.ProvisionerName, nil)
	values[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(rights.ProcessorName)

	difftest.Assert(t, "outcome", commandOutcome{
		Code:    exitConfig,
		Reports: oneReport,
	}, provisionReport(t, values, "nats.inbox_prefix_denied"))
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
		clock.System{},
		life,
		logtest.Logger(logs),
	))
	published, _ := journalsOf(t)(journalLayer(conns, options, life, logtest.Logger(logs)))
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

func TestProvisionWithoutRoomEndsWithOneLineThatNamesTheSettings(t *testing.T) {
	url := startNATS(t, singleNATSNode, func(options *server.Options) {
		options.JetStreamMaxStore = devFileStore
	}).URLs()[0]

	got := provisionWithValues(provisionerValues(t, url, map[string]string{
		envStreamMaxBytes: "4GiB",
	}))

	lines := strings.Split(strings.TrimSpace(got.Stderr), "\n")
	refusal := lines[len(lines)-1]
	difftest.Assert(t, "code, start and end of the last line, and the streams", []any{exitConfig, true, true, []string(nil)}, []any{
		got.Code,
		strings.HasPrefix(refusal, "NATS has no room for the streams: "),
		strings.HasSuffix(refusal, " — lower STREAM_MAX_BYTES or SKETCH_MAX_ENTRIES, or raise max_file_store of every "+
			"NATS server (or the storage limit of the account, if it has one)"),
		natsjstest.StreamNames(t, url),
	})
}
