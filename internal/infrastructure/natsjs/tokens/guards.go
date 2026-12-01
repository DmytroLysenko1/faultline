package tokens

import (
	"errors"
	"fmt"
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	ProbeSubject = subjectPrefix + "zz-probe"
	readBody     = `{"last_by_subj":"` + ProbeSubject + `"}`
	probeToken   = "zz-probe."
)

const IsolatedAPIPrefix natsjs.APIPrefix = "$JS.TOKENS."

var ErrUnknownAPIPrefix = errors.New("unknown tokens API prefix")

func ParseAPIPrefix(raw string) (natsjs.APIPrefix, error) {
	prefix := natsjs.APIPrefix(raw)
	if !slices.Contains([]natsjs.APIPrefix{natsjs.LocalAPIPrefix, IsolatedAPIPrefix}, prefix) {
		return "", fmt.Errorf("%w %q, want %s or %s", ErrUnknownAPIPrefix, raw, natsjs.LocalAPIPrefix, IsolatedAPIPrefix)
	}
	return prefix, nil
}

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

func GuardTargets(scope natsjs.ProbeScope, apiPrefix natsjs.APIPrefix) []natsjs.ProbeTarget {
	targets := slices.Concat(
		natsjs.StreamGuards(StreamName, roleGuardedOps()),
		[]natsjs.ProbeTarget{natsjs.SubjectGuard(ProbeSubject, StreamName)},
		lo.FlatMap(readPrefixes(apiPrefix), readGuards),
	)
	if !scope.Clustered {
		return targets
	}
	return append(targets, natsjs.AccountGuards(scope.Account, StreamName)...)
}

func RoleGuards(scope natsjs.ProbeScope, apiPrefix natsjs.APIPrefix) []natsjs.ProbeTarget {
	return slices.Concat(
		GuardTargets(scope, apiPrefix),
		natsjs.InboxGuards(),
		natsjs.StreamWriteGuards(),
		natsjs.MonitorGuards(),
	)
}

func readPrefixes(apiPrefix natsjs.APIPrefix) []natsjs.APIPrefix {
	return slices.Compact(slices.Sorted(slices.Values([]natsjs.APIPrefix{natsjs.LocalAPIPrefix, apiPrefix})))
}

func readGuards(prefix natsjs.APIPrefix, _ int) []natsjs.ProbeTarget {
	read := prefix.MsgGet(StreamName)
	neighbour := prefix.Subject(probeToken + natsjs.PlaceIndex)
	return []natsjs.ProbeTarget{
		natsjs.SubscribeGuard(read, read, "", read, []byte(readBody)),
		natsjs.SubscribeGuard(prefix.All(), neighbour, "", neighbour, nil),
	}
}

func RoleDeny() []string {
	return slices.Concat(guardedSubjects(roleGuardedOps()), []string{
		allSubjects,
		natsjs.LocalAPIPrefix.AnyAccount(),
	})
}

func CommandDeny() []string {
	return append(guardedSubjects(commandGuardedOps()), natsjs.LocalAPIPrefix.AnyAccount())
}

func guardedSubjects(ops []natsjs.StreamOp) []string {
	return lo.Map(natsjs.StreamGuards(StreamName, ops), func(target natsjs.ProbeTarget, _ int) string {
		return target.Subject
	})
}
