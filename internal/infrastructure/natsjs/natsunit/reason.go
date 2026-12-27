package natsunit

import (
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type unreadReason string

const (
	reasonNone        unreadReason = ""
	reasonNoLeader    unreadReason = "no_leader"
	reasonNoQuorum    unreadReason = "no_quorum"
	reasonMissing     unreadReason = "missing"
	reasonBeyondTail  unreadReason = "position_beyond_tail"
	reasonRecordsGone unreadReason = "records_gone"
	reasonNoJournal   unreadReason = "no_journal_reading"
	reasonNoAnswer    unreadReason = "no_answer"
	reasonNotRead     unreadReason = "not_read_yet"
	reasonFailed      unreadReason = "failed"
)

type unreadRule struct {
	target error
	reason unreadReason
}

func unreadRules() []unreadRule {
	return []unreadRule{
		{
			target: errJournalUnread,
			reason: reasonNoJournal,
		},
		{
			target: natsjs.ErrNoLeader,
			reason: reasonNoLeader,
		},
		{
			target: natsjs.ErrNoQuorum,
			reason: reasonNoQuorum,
		},
		{
			target: jetstream.ErrStreamNotFound,
			reason: reasonMissing,
		},
		{
			target: tail.ErrBeyondTail,
			reason: reasonBeyondTail,
		},
		{
			target: tail.ErrRecordsGone,
			reason: reasonRecordsGone,
		},
	}
}

func answeredDespite(err error) bool {
	return err == nil || natsjs.Replied(err) || errors.Is(err, tail.ErrNoServerTime)
}

func unreadReasonOf(err error) unreadReason {
	rules := unreadRules()
	matched := slices.IndexFunc(rules, func(rule unreadRule) bool {
		return errors.Is(err, rule.target)
	})
	if matched >= 0 {
		return rules[matched].reason
	}
	if natsjs.Temporary(err) {
		return reasonNoAnswer
	}
	return reasonFailed
}
