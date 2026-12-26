package main

import "github.com/DmytroLysenko1/faultline/internal/application/rolestack"

const (
	envBuildCommit     = "BUILD_COMMIT"
	envBuildCommitTime = "BUILD_COMMIT_TIME"
	envBuildModified   = "BUILD_MODIFIED"
)

func loadVersion(current *process) rolestack.Version {
	build, _ := current.ReadBuild()
	commit, _ := current.Lookup(envBuildCommit)
	commitTime, _ := current.Lookup(envBuildCommitTime)
	modified, _ := current.Lookup(envBuildModified)
	return rolestack.VersionOf(build, rolestack.Version{
		Commit:     commit,
		CommitTime: commitTime,
		Modified:   modified,
	})
}
