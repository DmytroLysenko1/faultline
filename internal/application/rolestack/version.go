package rolestack

import (
	"cmp"
	"context"
	"log/slog"
	"runtime/debug"
)

const (
	EventVersion = "lifecycle.version"

	settingCommit     = "vcs.revision"
	settingCommitTime = "vcs.time"
	settingModified   = "vcs.modified"
	unknownFact       = "unknown"
)

type Version struct {
	Commit     string
	CommitTime string
	Modified   string
	GoVersion  string
}

func VersionOf(readBuild func() (*debug.BuildInfo, bool)) Version {
	build, found := readBuild()
	if !found {
		return Version{}
	}
	recorded := make(map[string]string, len(build.Settings))
	for _, setting := range build.Settings {
		recorded[setting.Key] = setting.Value
	}
	return Version{
		Commit:     recorded[settingCommit],
		CommitTime: recorded[settingCommitTime],
		Modified:   recorded[settingModified],
		GoVersion:  build.GoVersion,
	}
}

func LogVersion(ctx context.Context, logger *slog.Logger, clock timeSource, version Version) {
	logUnhidden(ctx, logger, clock, EventVersion,
		slog.String("commit", cmp.Or(version.Commit, unknownFact)),
		slog.String("commit_time", cmp.Or(version.CommitTime, unknownFact)),
		slog.String("modified", cmp.Or(version.Modified, unknownFact)),
		slog.String("go_version", cmp.Or(version.GoVersion, unknownFact)),
	)
}
