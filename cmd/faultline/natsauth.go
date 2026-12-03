package main

import (
	"errors"
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	eventAuthNotRequired     = "nats.auth_not_required"
	eventAuthProbeUnresolved = "nats.auth_probe_unresolved"
	eventPayloadLimit        = "nats.payload_limit"

	reasonAnonymousAdmitted    = "anonymous_admitted"
	reasonPlaintextAllowed     = "plaintext_allowed"
	reasonIdentityNotMapped    = "identity_not_mapped"
	reasonSystemAccountMissing = "system_account_missing"

	hintAnonymousAdmitted    = "give every NATS client an identity and no no_auth_user: hack/natsaccounts"
	hintPlaintextAllowed     = "remove allow_non_tls"
	hintIdentityNotMapped    = "set verify_and_map and name the NATS user exactly as one of the certificate names"
	hintSystemAccountMissing = "enable the system account"
	hintMaxPayload           = "raise max_payload on the NATS server to the need the error names"
	hintAuthProbeUnresolved  = "every configured NATS URL must answer a dial without identity and the user needs publish " +
		"on $SYS.REQ.USER.INFO; a restart repeats the proof"
)

type authRefusal struct {
	sentinel error
	reason   string
	hint     string
}

var authRefusals = []authRefusal{
	{
		sentinel: natsjs.ErrAnonymousAdmitted,
		reason:   reasonAnonymousAdmitted,
		hint:     hintAnonymousAdmitted,
	},
	{
		sentinel: natsjs.ErrPlaintextAllowed,
		reason:   reasonPlaintextAllowed,
		hint:     hintPlaintextAllowed,
	},
	{
		sentinel: natsjs.ErrIdentityNotMapped,
		reason:   reasonIdentityNotMapped,
		hint:     hintIdentityNotMapped,
	},
	{
		sentinel: natsjs.ErrNoSystemAccount,
		reason:   reasonSystemAccountMissing,
		hint:     hintSystemAccountMissing,
	},
}

func authRefusalOf(err error) (authRefusal, bool) {
	_, proved := errors.AsType[*natsjs.AuthError](err)
	index := slices.IndexFunc(authRefusals, func(refusal authRefusal) bool {
		return errors.Is(err, refusal.sentinel)
	})
	if !proved || index < 0 {
		return authRefusal{}, false
	}
	return authRefusals[index], true
}

func natsOutcome(stage string, err error) (exitOutcome, bool) {
	return ruleOutcome(natsExitRules(), &observed{
		err:   err,
		stage: stage,
	})
}

func natsExitRules() []exitRule {
	return slices.Concat(authExitRules(), probeExitRules(), []exitRule{
		{
			applies: payloadLimited,
			outcome: payloadLimitOutcome,
		},
		{
			applies: drifted,
			outcome: topologyDriftOutcome,
		},
	})
}

func payloadLimited(seen *observed) bool {
	return errors.Is(seen.err, natsjs.ErrPayloadLimit)
}

func payloadLimitOutcome(seen *observed) exitOutcome {
	return probeOutcome(seen, exitConfig, eventPayloadLimit, hintMaxPayload)
}

func authExitRules() []exitRule {
	return []exitRule{
		{
			applies: authRefused,
			outcome: authRefusedOutcome,
		},
		{
			applies: authInboxDenied,
			outcome: authInboxDeniedOutcome,
		},
		{
			applies: authUnresolved,
			outcome: authUnresolvedOutcome,
		},
	}
}

func authErrorOf(seen *observed) (*natsjs.AuthError, bool) {
	return errors.AsType[*natsjs.AuthError](seen.err)
}

func authRefused(seen *observed) bool {
	_, refused := authRefusalOf(seen.err)
	return refused
}

func authRefusedOutcome(seen *observed) exitOutcome {
	failure, _ := authErrorOf(seen)
	refusal, _ := authRefusalOf(seen.err)
	return probeOutcome(seen, exitConfig, eventAuthNotRequired, refusal.hint,
		slog.String("at", failure.At),
		slog.String("reason", refusal.reason))
}

func authInboxDenied(seen *observed) bool {
	_, proved := authErrorOf(seen)
	return proved && errors.Is(seen.err, natsjs.ErrInboxPrefixDenied)
}

func authInboxDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := authErrorOf(seen)
	return probeOutcome(seen, exitConfig, eventInboxPrefixDenied, hintInboxPrefixDenied, slog.String("at", failure.At))
}

func authUnresolved(seen *observed) bool {
	_, proved := authErrorOf(seen)
	return proved
}

func authUnresolvedOutcome(seen *observed) exitOutcome {
	return probeOutcome(seen, exitFailure, eventAuthProbeUnresolved, hintAuthProbeUnresolved)
}
