package natsjs

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	InboxDeny           = "_INBOX.>"
	probeToken          = "zz-probe"
	probeAbsentConsumer = probeToken + "/absent"
	probeSubject        = probeToken + subjectSeparator + PlaceIndex
	probeInbox          = defaultInboxPrefix + subjectSeparator + probeSubject
	allSubjects         = ">"
	anyToken            = "*"
	deadLetterStream    = "DLQ"
	kvStreamPrefix      = "KV_"
	accountConnz        = "$SYS.REQ.ACCOUNT.PING.CONNZ"
	serverConnz         = "$SYS.REQ.SERVER.PING.CONNZ"
	accountRequests     = "$SYS.REQ.ACCOUNT.>"
	serverRequests      = "$SYS.REQ.SERVER.>"
	inboxPrefixLowest   = 'a'
	inboxPrefixHighest  = 'z'
	inboxDigitLowest    = '0'
	inboxDigitHighest   = '9'
	inboxPrefixSubjects = subjectSeparator + allSubjects
)

var ErrInvalidInboxPrefix = errors.New("inbox prefix must be _INBOX. followed by lowercase letters or digits")

func InboxGuards(_ ProbeScope) []ProbeTarget {
	return []ProbeTarget{
		ControlGuard(LocalAPIPrefix.Info(), nil),
		SubscribeGuard(allSubjects, probeSubject, "", probeSubject, nil),
		SubscribeGuard(InboxDeny, LocalAPIPrefix.Info(), probeInbox, probeInbox, nil),
		SubscribeGuard(probeInbox, LocalAPIPrefix.Info(), probeInbox, probeInbox, nil),
		SubscribeGuard(probeInbox+".t", LocalAPIPrefix.Info(), probeInbox+".t", probeInbox+".t", nil),
		InboxGuard(),
	}
}

func StreamWriteGuards(_ ProbeScope) []ProbeTarget {
	return slices.Concat(
		StreamCreateGuard(ProbeScope{}),
		StreamGuards(probeName, []StreamOp{
			StreamUpdate,
			StreamDelete,
			StreamRestore,
		}),
	)
}

func DestroyGuards(kvBuckets ...string) []ProbeTarget {
	return slices.Concat(
		StreamGuards(probeName, []StreamOp{StreamMsgDelete}),
		cleanupGuards(deadLetterStream),
		lo.FlatMap(kvBuckets, func(bucket string, _ int) []ProbeTarget {
			return cleanupGuards(kvStreamPrefix + bucket)
		}),
	)
}

func PublishOnlyGuards(_ ProbeScope) []ProbeTarget {
	return cleanupGuards(probeName)
}

func cleanupGuards(stream string) []ProbeTarget {
	consumerDelete := PublishGuard(LocalAPIPrefix.consumerDelete(stream, probeAbsentConsumer), nil, nil)
	return append(StreamGuards(stream, []StreamOp{StreamPurge}), consumerDelete)
}

func MonitorGuards(_ ProbeScope) []ProbeTarget {
	return []ProbeTarget{
		PublishGuard(accountConnz, []byte(`{}`), nil),
		PublishGuard(serverConnz, []byte(`{}`), nil),
	}
}

func RoleSubDeny(prefixes ...APIPrefix) []string {
	return append([]string{LocalAPIPrefix.All()}, lo.Map(prefixes, func(prefix APIPrefix, _ int) string {
		return prefix.All()
	})...)
}

func StreamWriteDeny() []string {
	return lo.Map([]StreamOp{StreamCreate, StreamUpdate, StreamDelete, StreamRestore}, func(op StreamOp, _ int) string {
		return LocalAPIPrefix.Stream(op, anyToken)
	})
}

func StreamDestroyDeny(kvBuckets ...string) []string {
	return append([]string{
		LocalAPIPrefix.Stream(StreamMsgDelete, anyToken),
		LocalAPIPrefix.Stream(StreamPurge, deadLetterStream),
		LocalAPIPrefix.consumerDelete(deadLetterStream, anyToken),
	}, lo.FlatMap(kvBuckets, func(bucket string, _ int) []string {
		return []string{
			LocalAPIPrefix.Stream(StreamPurge, kvStreamPrefix+bucket),
			LocalAPIPrefix.consumerDelete(kvStreamPrefix+bucket, anyToken),
		}
	})...)
}

func PublishOnlyDeny() []string {
	return []string{
		LocalAPIPrefix.Stream(StreamPurge, anyToken),
		LocalAPIPrefix.anyConsumerDelete(),
	}
}

func MonitorDeny() []string {
	return []string{
		accountRequests,
		serverRequests,
	}
}

func RoleInboxPrefix(role string) string {
	return defaultInboxPrefix + subjectSeparator + role
}

func RoleSubAllow(role string) []string {
	return []string{RoleInboxPrefix(role) + inboxPrefixSubjects}
}

func ParseInboxPrefix(raw string) (string, error) {
	name, found := strings.CutPrefix(raw, defaultInboxPrefix+subjectSeparator)
	if !found || name == "" || strings.ContainsFunc(name, notInboxRune) {
		return "", fielderr.Refused(fmt.Errorf("%q: %w", raw, ErrInvalidInboxPrefix))
	}
	return raw, nil
}

func notInboxRune(r rune) bool {
	lower := r >= inboxPrefixLowest && r <= inboxPrefixHighest
	digit := r >= inboxDigitLowest && r <= inboxDigitHighest
	return !lower && !digit
}
