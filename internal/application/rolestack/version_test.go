package rolestack_test

import (
	"log/slog"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func buildWith(settings ...debug.BuildSetting) *debug.BuildInfo {
	return &debug.BuildInfo{
		Settings: settings,
	}
}

func TestVersionOfPrefersTheRecordedCommitAndNeverMixesTwoSources(t *testing.T) {
	stamped := rolestack.Version{
		Commit:     "aaaa",
		CommitTime: "2026-12-01T00:00:00Z",
		Modified:   "false",
	}
	type args struct {
		Build   *debug.BuildInfo
		Stamped rolestack.Version
	}
	tests := []struct {
		name string
		args args
		want rolestack.Version
	}{
		{
			name: "recorded by the go command",
			args: args{
				Build: buildWith(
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
				Stamped: stamped,
			},
			want: rolestack.Version{
				Commit:     "bbbb",
				CommitTime: "2026-12-26T10:00:00Z",
				Modified:   "true",
			},
		},
		{
			name: "recorded in part",
			args: args{
				Build: buildWith(debug.BuildSetting{
					Key:   "vcs.revision",
					Value: "bbbb",
				}),
				Stamped: stamped,
			},
			want: rolestack.Version{
				Commit: "bbbb",
			},
		},
		{
			name: "stamped into the image",
			args: args{
				Build:   buildWith(),
				Stamped: stamped,
			},
			want: rolestack.Version{
				Commit:     "aaaa",
				CommitTime: "2026-12-01T00:00:00Z",
				Modified:   "false",
			},
		},
		{
			name: "no source of the commit",
			args: args{
				Build: buildWith(),
			},
		},
		{
			name: "no build information",
			args: args{
				Stamped: stamped,
			},
			want: rolestack.Version{
				Commit:     "aaaa",
				CommitTime: "2026-12-01T00:00:00Z",
				Modified:   "false",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rolestack.VersionOf(tt.args.Build, tt.args.Stamped)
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
			},
			want: []map[string]any{{
				"time":        "2026-12-20T10:30:00Z",
				"level":       logtest.LevelInfo,
				"msg":         "lifecycle.version",
				"commit":      "aaaa",
				"commit_time": "2026-12-01T00:00:00Z",
				"modified":    "true",
				"go_version":  runtime.Version(),
			}},
		},
		{
			name: "nothing known",
			want: []map[string]any{{
				"time":        "2026-12-20T10:30:00Z",
				"level":       logtest.LevelInfo,
				"msg":         "lifecycle.version",
				"commit":      "unknown",
				"commit_time": "unknown",
				"modified":    "unknown",
				"go_version":  runtime.Version(),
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
