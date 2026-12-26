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

func VersionOf(readBuild func() (*debug.BuildInfo, bool), stamped Version) Version {
	build, found := readBuild()
	if !found {
		return stamped
	}
	version := recordedVersion(build.Settings)
	if version.Commit == "" {
		version = stamped
	}
	version.GoVersion = build.GoVersion
	return version
}

func recordedVersion(settings []debug.BuildSetting) Version {
	recorded := make(map[string]string, len(settings))
	for _, setting := range settings {
		recorded[setting.Key] = setting.Value
	}
	return Version{
		Commit:     recorded[settingCommit],
		CommitTime: recorded[settingCommitTime],
		Modified:   recorded[settingModified],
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
