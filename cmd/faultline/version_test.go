package main

import (
	"runtime"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

type versionedCommand struct {
	name         string
	user         string
	stop         rolestack.Notify
	upToVersion  []string
	foreignInbox string
}

func versionedCommands() []versionedCommand {
	roleLines := []string{rolestack.EventMemoryLimit, rolestack.EventVersion}
	return []versionedCommand{
		{
			name:         commandAll,
			user:         rights.AllName,
			stop:         signaltest.AlreadySignalled,
			upToVersion:  roleLines,
			foreignInbox: rights.ProvisionerName,
		},
		{
			name:         commandIngester,
			user:         rights.IngesterName,
			stop:         signaltest.AlreadySignalled,
			upToVersion:  roleLines,
			foreignInbox: rights.ProvisionerName,
		},
		{
			name:         commandProcessor,
			user:         rights.ProcessorName,
			stop:         signaltest.AlreadySignalled,
			upToVersion:  roleLines,
			foreignInbox: rights.ProvisionerName,
		},
		{
			name:         commandProvision,
			user:         rights.ProvisionerName,
			stop:         signaltest.NewNotify().Context,
			upToVersion:  []string{rolestack.EventVersion},
			foreignInbox: rights.ProcessorName,
		},
	}
}

func (c *versionedCommand) values(t *testing.T, url string) map[string]string {
	t.Helper()
	return credsValues(t, url, c.user, map[string]string{
		envBuildCommit:     "aaaa",
		envBuildCommitTime: "2026-12-01T00:00:00Z",
		envBuildModified:   "false",
		envOTLPAddr:        porttest.Loopback,
		envOTLPHTTPAddr:    porttest.Loopback,
		envAPIAddr:         porttest.Loopback,
	})
}

type versionedStart struct {
	Code        int
	UpToVersion []string
	Versions    []map[string]any
}

func upToVersion(messages []string) []string {
	index := slices.Index(messages, rolestack.EventVersion)
	if index < 0 {
		return messages
	}
	return messages[:index+1]
}

func (c *versionedCommand) start(
	t *testing.T,
	values map[string]string,
	readBuild func() (*debug.BuildInfo, bool),
	notify rolestack.Notify,
) versionedStart {
	t.Helper()
	logs := &logtest.Buffer{}
	code := realMain(&process{
		Args:           []string{c.name},
		Lookup:         environment(values),
		ReadBuild:      readBuild,
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: (&recordedLimit{}).setLimit,
		Stderr:         logs,
		Hostname:       podHostname,
		Notify:         notify,
	})
	messages := logtest.Messages(logs.Records(t))
	versions := logs.All(t, rolestack.EventVersion)
	return versionedStart{
		Code:        code,
		UpToVersion: upToVersion(messages),
		Versions:    logtest.Picked(versions, "level", "commit", "commit_time", "modified", "go_version"),
	}
}

func TestEveryCommandLogsTheVersionOfItsImageOnceBeforeItsWork(t *testing.T) {
	url := rightstest.StartOpened(t, nil).URLs()[0]
	for _, command := range versionedCommands() {
		t.Run(command.name, func(t *testing.T) {
			got := command.start(t, command.values(t, url), noBuildRecord, command.stop)
			difftest.Assert(t, "start", versionedStart{
				Code:        exitOK,
				UpToVersion: command.upToVersion,
				Versions: []map[string]any{{
					"level":       logtest.LevelInfo,
					"commit":      "aaaa",
					"commit_time": "2026-12-01T00:00:00Z",
					"modified":    "false",
					"go_version":  runtime.Version(),
				}},
			}, got)
		})
	}
}

func TestAStartThatNATSRefusesHasLoggedItsRecordedVersion(t *testing.T) {
	url := rightstest.StartOpened(t, nil).URLs()[0]
	recorded := func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Settings: []debug.BuildSetting{{
				Key:   "vcs.revision",
				Value: "bbbb",
			}},
		}, true
	}
	for _, command := range versionedCommands() {
		t.Run(command.name, func(t *testing.T) {
			values := command.values(t, url)
			values[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(command.foreignInbox)
			got := command.start(t, values, recorded, signaltest.NewNotify().Context)
			difftest.Assert(t, "start", versionedStart{
				Code:        exitConfig,
				UpToVersion: command.upToVersion,
				Versions: []map[string]any{{
					"level":       logtest.LevelInfo,
					"commit":      "bbbb",
					"commit_time": "unknown",
					"modified":    "unknown",
					"go_version":  runtime.Version(),
				}},
			}, got)
		})
	}
}
