package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	stageConnWriteProbe       = "conn/write_probe"
	eventWriteNotDenied       = "nats.write_not_denied"
	eventWriteProbeUnresolved = "nats.write_probe_unresolved"
	eventInboxPrefixDenied    = "nats.inbox_prefix_denied"
	hintInboxPrefixDenied     = "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	hintWriteNotDenied = "the NATS user of this link may call the listed subjects; its rights must deny them " +
		"(JetStream API calls that change or destroy streams, consumers, messages or the token bucket, " +
		"and server monitoring); take the rights from the generator output (hack/natsaccounts)"
	hintSilentProbe = "NATS did not answer the write probe on this link within "
	hintProbeAccess = "the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
	hintProbeScope = "NATS did not name the account of the user of this link; " + hintProbeAccess
)

func hintWriteProbeUnresolved() string {
	return hintSilentProbe + natsjs.ProbeBudget.String() + "; in a cluster " + hintProbeAccess
}

func admitStages() map[natsjs.AdmitStep]string {
	return map[natsjs.AdmitStep]string{
		natsjs.StepProveAuth:   stageConnDial,
		natsjs.StepCheckDenied: stageConnWriteProbe,
	}
}

func (u *connUnit) guardLink(ctx context.Context, link *natsjs.Link) {
	outcome, found := natsOutcome(stageConnWriteProbe, natsjs.CheckDenied(ctx, link, u.guards))
	if !found {
		return
	}
	if outcome.code == exitFailure {
		outcome.level = slog.LevelWarn
	}
	logOutcome(ctx, u.logger, &outcome)
}

func probeExitRules() []exitRule {
	return []exitRule{
		{
			applies: probeFailedWith(natsjs.ErrInboxPrefixDenied),
			outcome: inboxPrefixDeniedOutcome,
		},
		{
			applies: probeFailedWith(natsjs.ErrWriteNotDenied),
			outcome: writeNotDeniedOutcome,
		},
		{
			applies: probeFailedWith(natsjs.ErrNoSystemAccount),
			outcome: scopeWithoutSystemAccountOutcome,
		},
		{
			applies: writeProbeUnresolved,
			outcome: writeProbeUnresolvedOutcome,
		},
	}
}

func probeFailedWith(sentinel error) func(*observed) bool {
	return func(seen *observed) bool {
		failure, found := errors.AsType[*natsjs.WriteProbeError](seen.err)
		return found && errors.Is(failure, sentinel)
	}
}

func inboxPrefixDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.err)
	return probeOutcome(seen, exitConfig, eventInboxPrefixDenied, hintInboxPrefixDenied,
		slog.String("link", failure.Link),
		slog.String("prefix", failure.Prefix))
}

func writeProbeUnresolved(seen *observed) bool {
	_, found := errors.AsType[*natsjs.WriteProbeError](seen.err)
	return found
}

func writeNotDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.err)
	return probeOutcome(seen, exitConfig, eventWriteNotDenied, hintWriteNotDenied,
		slog.String("link", failure.Link),
		slog.Any("open", failure.Open))
}

func scopeWithoutSystemAccountOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.err)
	return probeOutcome(seen, exitConfig, eventWriteProbeUnresolved, hintSystemAccountMissing,
		slog.String("link", failure.Link))
}

func writeProbeUnresolvedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.err)
	if errors.Is(failure, natsjs.ErrProbeScope) {
		return probeOutcome(seen, exitFailure, eventWriteProbeUnresolved, hintProbeScope, slog.String("link", failure.Link))
	}
	return probeOutcome(seen, exitFailure, eventWriteProbeUnresolved, hintWriteProbeUnresolved(),
		slog.String("link", failure.Link),
		slog.Any("unresolved", failure.Unresolved))
}

func probeOutcome(seen *observed, code int, event, hint string, attrs ...slog.Attr) exitOutcome {
	return exitOutcome{
		code:   code,
		state:  stateAborting,
		reason: reasonStartFailed,
		level:  slog.LevelError,
		event:  event,
		attrs:  append(stageAttrs(seen, seen.err), attrs...),
		hint:   hint,
	}
}
