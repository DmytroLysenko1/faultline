package selfalert

func TokenRules() []Rule {
	return []Rule{
		flagRule(AuthDirectoryStale, tokensOf, func(tokens *Tokens) bool {
			return tokens.Stale
		}),
		flagRule(AuthSequenceRegressed, tokenEpochOf, func(epoch *TokenEpoch) bool {
			return epoch.Regressed
		}),
		flagRule(AuthRevokeBlocked, tokenBucketOf, func(bucket *TokenBucket) bool {
			return bucket.RevokeBlocked
		}),
		flagRule(AuthBucketDrift, tokenBucketOf, func(bucket *TokenBucket) bool {
			return bucket.Drifted
		}),
		heldCountRule(AuthEpochChanged, countHold, tokenEpochOf, func(epoch *TokenEpoch) uint64 {
			return epoch.Changes
		}),
		heldCountRule(AuthMassRevoke, countHold, tokenGrantsOf, func(grants *TokenGrants) uint64 {
			return grants.MassRevokes
		}),
	}
}

func tokensOf(sample *Sample) *Tokens {
	return sample.Tokens
}

func tokenBucketOf(sample *Sample) *TokenBucket {
	return sample.TokenBucket
}

func tokenEpochOf(sample *Sample) *TokenEpoch {
	return sample.TokenEpoch
}

func tokenGrantsOf(sample *Sample) *TokenGrants {
	return sample.TokenGrants
}
