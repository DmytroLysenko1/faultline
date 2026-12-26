package rolestack_test

import (
	"log/slog"
	"runtime/debug"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const buildGo = "go1.27.5"

func buildWith(settings ...debug.BuildSetting) *debug.BuildInfo {
	return &debug.BuildInfo{
		GoVersion: buildGo,
		Settings:  settings,
	}
}

func TestVersionOfTakesOnlyWhatTheGoCommandRecorded(t *testing.T) {
	tests := []struct {
		name string
		args *debug.BuildInfo
		want rolestack.Version
	}{
		{
			name: "built in a git tree",
			args: buildWith(
				debug.BuildSetting{
					Key:   "vcs",
					Value: "git",
				},
				debug.BuildSetting{
					Key:   "vcs.revision",
					Value: "bbbb",
				},
				debug.BuildSetting{
					Key:   "vcs.time",
					Value: "2026-12-26T10:00:00Z",
				},
				debug.BuildSetting{
					Key:   "vcs.modified",
					Value: "true",
				},
			),
			want: rolestack.Version{
				Commit:     "bbbb",
				CommitTime: "2026-12-26T10:00:00Z",
				Modified:   "true",
				GoVersion:  "go1.27.5",
			},
		},
		{
			name: "built without git",
			args: buildWith(),
			want: rolestack.Version{
				GoVersion: "go1.27.5",
			},
		},
		{
			name: "no build information",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rolestack.VersionOf(func() (*debug.BuildInfo, bool) {
				return tt.args, tt.args != nil
			})
			difftest.Assert(t, "version", tt.want, got)
		})
	}
}

func TestTheVersionLineShowsAtEveryLogLevelAndNamesWhatIsUnknown(t *testing.T) {
	tests := []struct {
		name string
		args rolestack.Version
		want []map[string]any
	}{
		{
			name: "all known",
			args: rolestack.Version{
				Commit:     "aaaa",
				CommitTime: "2026-12-01T00:00:00Z",
				Modified:   "true",
				GoVersion:  buildGo,
			},
			want: []map[string]any{{
				"time":        "2026-12-20T10:30:00Z",
				"level":       "INFO",
				"msg":         "lifecycle.version",
				"commit":      "aaaa",
				"commit_time": "2026-12-01T00:00:00Z",
				"modified":    "true",
				"go_version":  "go1.27.5",
			}},
		},
		{
			name: "nothing known",
			want: []map[string]any{{
				"time":        "2026-12-20T10:30:00Z",
				"level":       "INFO",
				"msg":         "lifecycle.version",
				"commit":      "unknown",
				"commit_time": "unknown",
				"modified":    "unknown",
				"go_version":  "unknown",
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
				Level: slog.LevelError,
			}))
			rolestack.LogVersion(t.Context(), logger, clocktest.Fixed{
				At: time.Date(2026, time.December, 20, 10, 30, 0, 0, time.UTC),
			}, tt.args)
			difftest.Assert(t, "lines at the error level", tt.want, logs.Records(t))
		})
	}
}
