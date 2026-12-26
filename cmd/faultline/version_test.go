package main

import (
	"runtime"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

func TestEveryRoleLogsTheVersionOfItsImageOnceAtEveryLogLevel(t *testing.T) {
	url := rightstest.StartOpened(t, nil).URLs()[0]
	tests := []struct {
		name   string
		args   string
		user   string
		notify rolestack.Notify
	}{
		{
			name:   "all",
			args:   commandAll,
			user:   rights.AllName,
			notify: signaltest.AlreadySignalled,
		},
		{
			name:   "ingester",
			args:   commandIngester,
			user:   rights.IngesterName,
			notify: signaltest.AlreadySignalled,
		},
		{
			name:   "processor",
			args:   commandProcessor,
			user:   rights.ProcessorName,
			notify: signaltest.AlreadySignalled,
		},
		{
			name:   "provision",
			args:   commandProvision,
			user:   rights.ProvisionerName,
			notify: signaltest.NewNotify().Context,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			code := realMain(&process{
				Args: []string{tt.args},
				Lookup: environment(credsValues(t, url, tt.user, map[string]string{
					envBuildCommit:     "aaaa",
					envBuildCommitTime: "2026-12-01T00:00:00Z",
					envBuildModified:   "false",
					envLogLevel:        "error",
					envOTLPAddr:        porttest.Loopback,
					envOTLPHTTPAddr:    porttest.Loopback,
					envAPIAddr:         porttest.Loopback,
				})),
				ReadBuild:      noBuildRecord,
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stderr:         logs,
				Hostname:       podHostname,
				Notify:         tt.notify,
			})

			difftest.Assert(t, "exit code", exitOK, code)
			want := []map[string]any{{
				"level":       "INFO",
				"commit":      "aaaa",
				"commit_time": "2026-12-01T00:00:00Z",
				"modified":    "false",
				"go_version":  runtime.Version(),
			}}
			got := logtest.Picked(logs.All(t, "lifecycle.version"), "level", "commit", "commit_time", "modified", "go_version")
			difftest.Assert(t, "version lines", want, got)
		})
	}
}
