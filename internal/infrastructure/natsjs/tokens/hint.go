package tokens

import (
	"errors"
	"fmt"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
)

const (
	hintInitBucket  = "run faultline tokens init to create the token bucket"
	hintRecreate    = "follow the runbook Tokens / recreate the bucket"
	hintCheckList   = "check faultline tokens list"
	hintBucketDrift = "run faultline tokens init to reconcile the token bucket; " +
		"if it reports that the bucket needs recreating, " + hintRecreate
	hintRevokeLive = "the token may be live: run faultline tokens revoke %s, then faultline tokens list"
	hintFindLive   = "the token may be live: run faultline tokens list, then faultline tokens revoke <id>"
)

type hintRule struct {
	target error
	text   string
}

func Hint(err error) string {
	if live, isLive := errors.AsType[*tokenadmin.LiveTokenError](err); isLive {
		return fmt.Sprintf(hintRevokeLive, live.ID)
	}
	rules := hintRules()
	matched := slices.IndexFunc(rules, func(rule hintRule) bool {
		return errors.Is(err, rule.target)
	})
	if matched < 0 {
		return ""
	}
	return rules[matched].text
}

func hintRules() []hintRule {
	return []hintRule{
		{
			target: ErrBucketMissing,
			text:   hintInitBucket,
		},
		{
			target: ErrNeedsRecreate,
			text:   hintRecreate,
		},
		{
			target: ErrIrreversible,
			text:   hintRecreate,
		},
		{
			target: ErrBucketDrift,
			text:   hintBucketDrift,
		},
		{
			target: tokenadmin.ErrLiveTokenNotShown,
			text:   hintFindLive,
		},
		{
			target: tokenadmin.ErrUnknownToken,
			text:   hintCheckList,
		},
	}
}
