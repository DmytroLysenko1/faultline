package natsexit

import (
	"errors"
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	eventAuthNotRequired     = "nats.auth_not_required"
	eventAuthProbeUnresolved = "nats.auth_probe_unresolved"

	reasonAnonymousAdmitted    = "anonymous_admitted"
	reasonPlaintextAllowed     = "plaintext_allowed"
	reasonIdentityNotMapped    = "identity_not_mapped"
	reasonSystemAccountMissing = "system_account_missing"

	hintAnonymousAdmitted    = "give every NATS client an identity and no no_auth_user: hack/natsaccounts"
	hintPlaintextAllowed     = "remove allow_non_tls"
	hintIdentityNotMapped    = "set verify_and_map and name the NATS user exactly as one of the certificate names"
	hintSystemAccountMissing = "enable the system account"
	hintAuthProbeUnresolved  = "every configured NATS URL must answer a dial without identity and the user needs publish " +
		"on $SYS.REQ.USER.INFO; a restart repeats the proof"
)

type authRefusal struct {
	sentinel error
	reason   string
	hint     string
}

func authRefusals() []authRefusal {
	return []authRefusal{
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
}

func authRefusalOf(err error) (authRefusal, bool) {
	_, proved := errors.AsType[*natsjs.AuthError](err)
	refusals := authRefusals()
	index := slices.IndexFunc(refusals, func(refusal authRefusal) bool {
		return errors.Is(err, refusal.sentinel)
	})
	if !proved || index < 0 {
		return authRefusal{}, false
	}
	return refusals[index], true
}

func authRules(inboxPrefixEnv string) []rolestack.Rule {
	return []rolestack.Rule{
		{
			Applies: authRefused,
			Outcome: authRefusedOutcome,
		},
		{
			Applies: authInboxDenied,
			Outcome: authInboxDeniedOutcome(inboxPrefixEnv),
		},
		{
			Applies: authUnresolved,
			Outcome: authUnresolvedOutcome,
		},
	}
}

func authErrorOf(seen *rolestack.Observed) (*natsjs.AuthError, bool) {
	return errors.AsType[*natsjs.AuthError](seen.Err)
}

func authRefused(seen *rolestack.Observed) bool {
	_, refused := authRefusalOf(seen.Err)
	return refused
}

func authRefusedOutcome(seen *rolestack.Observed) rolestack.Outcome {
	failure, _ := authErrorOf(seen)
	refusal, _ := authRefusalOf(seen.Err)
	return probeOutcome(seen, rolestack.ExitConfig, eventAuthNotRequired, refusal.hint,
		slog.String("at", failure.At),
		slog.String("reason", refusal.reason))
}

func authInboxDenied(seen *rolestack.Observed) bool {
	_, proved := authErrorOf(seen)
	return proved && errors.Is(seen.Err, natsjs.ErrInboxPrefixDenied)
}

func authInboxDeniedOutcome(inboxPrefixEnv string) func(*rolestack.Observed) rolestack.Outcome {
	return func(seen *rolestack.Observed) rolestack.Outcome {
		failure, _ := authErrorOf(seen)
		return probeOutcome(
			seen,
			rolestack.ExitConfig,
			eventInboxPrefixDenied,
			inboxPrefixEnv+hintInboxPrefixDenied,
			slog.String("at", failure.At),
		)
	}
}

func authUnresolved(seen *rolestack.Observed) bool {
	_, proved := authErrorOf(seen)
	return proved
}

func authUnresolvedOutcome(seen *rolestack.Observed) rolestack.Outcome {
	return probeOutcome(seen, rolestack.ExitFailure, eventAuthProbeUnresolved, hintAuthProbeUnresolved)
}
