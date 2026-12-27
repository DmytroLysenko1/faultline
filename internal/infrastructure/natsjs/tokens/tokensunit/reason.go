package tokensunit

import (
	"errors"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

type WaitReason string

const (
	ReasonBucketMissing    WaitReason = "bucket_missing"
	ReasonBucketLeaderless WaitReason = "bucket_leaderless"
	ReasonBucketQuorumless WaitReason = "bucket_quorumless"
)

type waitRule struct {
	target error
	reason WaitReason
}

func waitRules() []waitRule {
	return []waitRule{
		{
			target: tokens.ErrBucketMissing,
			reason: ReasonBucketMissing,
		},
		{
			target: natsjs.ErrNoLeader,
			reason: ReasonBucketLeaderless,
		},
		{
			target: natsjs.ErrNoQuorum,
			reason: ReasonBucketQuorumless,
		},
	}
}

func waitReasonOf(err error) (string, bool) {
	if !tokens.WaitsFor(err) {
		return "", false
	}
	rules := waitRules()
	matched := slices.IndexFunc(rules, func(rule waitRule) bool {
		return errors.Is(err, rule.target)
	})
	if matched < 0 {
		return streamwait.ReasonJetStreamUnavailable, true
	}
	return string(rules[matched].reason), true
}
