package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"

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
	index := slices.IndexFunc(authRefusals, func(refusal authRefusal) bool {
		return errors.Is(err, refusal.sentinel)
	})
	if index < 0 {
		return authRefusal{}, false
	}
	return authRefusals[index], true
}

func requireAuth(ctx context.Context, conn *natsjs.Conn, options *natsjs.ConnOptions) error {
	if err := natsjs.ProveAuth(ctx, conn, options); err != nil {
		return errors.Join(err, closeConn(ctx, conn))
	}
	return nil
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
	_, proved := authErrorOf(seen)
	_, refused := authRefusalOf(seen.err)
	return proved && refused
}

func authRefusedOutcome(seen *observed) exitOutcome {
	failure, _ := authErrorOf(seen)
	refusal, _ := authRefusalOf(seen.err)
	return probeOutcome(seen, exitConfig, eventAuthNotRequired,
		slog.String("at", failure.At),
		slog.String("reason", refusal.reason),
		slog.String("hint", refusal.hint))
}

func authInboxDenied(seen *observed) bool {
	_, proved := authErrorOf(seen)
	return proved && errors.Is(seen.err, natsjs.ErrInboxPrefixDenied)
}

func authInboxDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := authErrorOf(seen)
	return probeOutcome(seen, exitConfig, eventInboxPrefixDenied,
		slog.String("at", failure.At),
		slog.String("hint", hintInboxPrefixDenied))
}

func authUnresolved(seen *observed) bool {
	_, proved := authErrorOf(seen)
	return proved
}

func authUnresolvedOutcome(seen *observed) exitOutcome {
	return probeOutcome(seen, exitFailure, eventAuthProbeUnresolved)
}
