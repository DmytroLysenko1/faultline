package main

import (
	"runtime/debug"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

const (
	envBuildCommit     = "BUILD_COMMIT"
	envBuildCommitTime = "BUILD_COMMIT_TIME"
	envBuildModified   = "BUILD_MODIFIED"
)

func loadVersion(lookup lookupFunc) rolestack.Version {
	commit, _ := lookup(envBuildCommit)
	commitTime, _ := lookup(envBuildCommitTime)
	modified, _ := lookup(envBuildModified)
	return rolestack.VersionOf(debug.ReadBuildInfo, rolestack.Version{
		Commit:     commit,
		CommitTime: commitTime,
		Modified:   modified,
	})
}
