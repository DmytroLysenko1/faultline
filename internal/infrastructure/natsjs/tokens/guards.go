package tokens

import (
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	ProbeSubject   = subjectPrefix + "zz-probe"
	AccountAPIDeny = "$JS.API.ACCOUNT.>"
)

func roleGuardedOps() []natsjs.StreamOp {
	return []natsjs.StreamOp{
		natsjs.StreamDelete,
		natsjs.StreamPurge,
		natsjs.StreamUpdate,
		natsjs.StreamCreate,
		natsjs.StreamRestore,
		natsjs.StreamMsgDelete,
		natsjs.StreamPeerRemove,
		natsjs.StreamPeerEvacuate,
		natsjs.StreamLeaderStepdown,
		natsjs.StreamCancelMove,
	}
}

func commandGuardedOps() []natsjs.StreamOp {
	return []natsjs.StreamOp{
		natsjs.StreamRestore,
		natsjs.StreamMsgDelete,
		natsjs.StreamPeerRemove,
		natsjs.StreamPeerEvacuate,
		natsjs.StreamLeaderStepdown,
		natsjs.StreamCancelMove,
	}
}

func GuardTargets(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
	targets := append(natsjs.StreamGuards(streamName, roleGuardedOps()), natsjs.SubjectGuard(ProbeSubject, streamName))
	if !scope.Clustered {
		return targets
	}
	return append(targets, natsjs.AccountGuards(scope.Account, streamName)...)
}

func RoleDeny() []string {
	return slices.Concat(guardedSubjects(roleGuardedOps()), []string{
		allSubjects,
		AccountAPIDeny,
	})
}

func CommandDeny() []string {
	return append(guardedSubjects(commandGuardedOps()), AccountAPIDeny)
}

func guardedSubjects(ops []natsjs.StreamOp) []string {
	return lo.Map(natsjs.StreamGuards(streamName, ops), func(target natsjs.ProbeTarget, _ int) string {
		return target.Subject
	})
}
