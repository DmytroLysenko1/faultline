package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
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
	fileStore := natsSetting[int64](t, skeletonNATSSettings(t), natsJetStreamKey, natsFileStoreKey)
	url := startNATS(t, singleNATSNode, func(options *server.Options) {
		options.JetStreamMaxStore = fileStore
	}).URLs()[0]

	got := provisionWithValues(provisionerValues(t, url, map[string]string{
		envStreamMaxBytes: "4GiB",
	}))

	said := slices.DeleteFunc(strings.Split(strings.TrimSpace(got.Stderr), "\n"), func(line string) bool {
		return strings.HasPrefix(line, "{")
	})
	settings := []string{
		envStreamMaxBytes, envGraphMaxNodes, envGraphMaxEdges, envPairingMaxPending, envTombstoneMax, envMaxSeries,
		envSketchEntries, envWatermarkDelay, envAllowedLateness, envSlackWindows, envWindowSize,
	}
	unnamed := slices.DeleteFunc(settings, func(setting string) bool {
		return strings.Contains(strings.Join(said, "\n"), setting)
	})
	difftest.Assert(t, "code, lines that are not log records, settings not named", []any{exitConfig, 1, []string{}}, []any{
		got.Code,
		len(said),
		unnamed,
	})
}

func TestProvisionLogsAtItsLogLevel(t *testing.T) {
	type logged struct {
		Version bool
		Closed  bool
	}
	tests := []struct {
		name string
		args string
		want logged
	}{
		{
			name: "info",
			args: "info",
			want: logged{
				Version: true,
				Closed:  true,
			},
		},
		{
			name: "warn keeps only the version",
			args: "warn",
			want: logged{
				Version: true,
			},
		},
	}
	url := startNATS(t, singleNATSNode).URLs()[0]
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := provisionWithValues(provisionerValues(t, url, map[string]string{
				envLogLevel: tt.args,
			}))

			if got.Code != exitOK {
				t.Fatalf("provision = %d, want %d:\n%s", got.Code, exitOK, got.Stderr)
			}
			difftest.Assert(t, "info lines", tt.want, logged{
				Version: strings.Contains(got.Stderr, `"msg":"lifecycle.version"`),
				Closed:  strings.Contains(got.Stderr, `"msg":"nats.closed"`),
			})
		})
	}
}
