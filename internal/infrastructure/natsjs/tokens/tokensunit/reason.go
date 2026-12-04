package tokensunit

import (
	"errors"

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
			target: tokens.ErrNoLeader,
			reason: ReasonBucketLeaderless,
		},
		{
			target: tokens.ErrNoQuorum,
			reason: ReasonBucketQuorumless,
		},
	}
}

func waitReasonOf(err error) (string, bool) {
	if !tokens.WaitsFor(err) {
		return "", false
	}
	for _, rule := range waitRules() {
		if errors.Is(err, rule.target) {
			return string(rule.reason), true
		}
	}
	return streamwait.ReasonJetStreamUnavailable, true
}
