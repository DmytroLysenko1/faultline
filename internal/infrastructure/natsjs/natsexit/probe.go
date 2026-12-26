package natsexit

import (
	"errors"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	StageDial                 = "conn/dial"
	stageWriteProbe           = "conn/write_probe"
	eventWriteNotDenied       = "nats.write_not_denied"
	eventWriteProbeUnresolved = "nats.write_probe_unresolved"
	eventInboxPrefixDenied    = "nats.inbox_prefix_denied"
	hintInboxPrefixDenied     = " is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	hintWriteNotDenied = "the NATS user of this link may call the listed subjects; its rights must deny them " +
		"(JetStream API calls that change or destroy streams, consumers, messages or the token bucket, " +
		"and server monitoring); take the rights from the generator output (hack/natsaccounts); " +
		"new accounts hide the journal, the checkpoints and the tokens until the previous files are put back"
	hintSilentProbe = "NATS did not answer the write probe on this link within "
	hintProbeAccess = "the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
	hintProbeScope = "NATS did not name the account of the user of this link; " + hintProbeAccess
)

func hintWriteProbeUnresolved() string {
	return hintSilentProbe + natsjs.ProbeBudget.String() + "; in a cluster " + hintProbeAccess
}

func Stage(step natsjs.AdmitStep) string {
	return admitStages()[step]
}

func admitStages() map[natsjs.AdmitStep]string {
	return map[natsjs.AdmitStep]string{
		natsjs.StepProveAuth:   StageDial,
		natsjs.StepCheckDenied: stageWriteProbe,
	}
}

func GuardOutcome(err error, inboxPrefixEnv string) (rolestack.Outcome, bool) {
	outcome, found := outcomeOf(Rules(inboxPrefixEnv), stageWriteProbe, err)
	if !found {
		return outcome, false
	}
	if outcome.Code == rolestack.ExitFailure {
		outcome.Level = slog.LevelWarn
	}
	return outcome, true
}

func probeRules(inboxPrefixEnv string) []rolestack.Rule {
	return []rolestack.Rule{
		{
			Applies: probeFailedWith(natsjs.ErrInboxPrefixDenied),
			Outcome: inboxPrefixDeniedOutcome(inboxPrefixEnv),
		},
		{
			Applies: probeFailedWith(natsjs.ErrWriteNotDenied),
			Outcome: writeNotDeniedOutcome,
		},
		{
			Applies: probeFailedWith(natsjs.ErrNoSystemAccount),
			Outcome: scopeWithoutSystemAccountOutcome,
		},
		{
			Applies: writeProbeUnresolved,
			Outcome: writeProbeUnresolvedOutcome,
		},
	}
}

func probeFailedWith(sentinel error) func(*rolestack.Observed) bool {
	return func(seen *rolestack.Observed) bool {
		failure, found := errors.AsType[*natsjs.WriteProbeError](seen.Err)
		return found && errors.Is(failure, sentinel)
	}
}

func inboxPrefixDeniedOutcome(inboxPrefixEnv string) func(*rolestack.Observed) rolestack.Outcome {
	return func(seen *rolestack.Observed) rolestack.Outcome {
		failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.Err)
		return probeOutcome(seen, rolestack.ExitConfig, eventInboxPrefixDenied, inboxPrefixEnv+hintInboxPrefixDenied,
			slog.String("link", failure.Link),
			slog.String("prefix", failure.Prefix))
	}
}

func writeProbeUnresolved(seen *rolestack.Observed) bool {
	_, found := errors.AsType[*natsjs.WriteProbeError](seen.Err)
	return found
}

func writeNotDeniedOutcome(seen *rolestack.Observed) rolestack.Outcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.Err)
	return probeOutcome(seen, rolestack.ExitConfig, eventWriteNotDenied, hintWriteNotDenied,
		slog.String("link", failure.Link),
		slog.Any("open", failure.Open))
}

func scopeWithoutSystemAccountOutcome(seen *rolestack.Observed) rolestack.Outcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.Err)
	return probeOutcome(seen, rolestack.ExitConfig, eventWriteProbeUnresolved, hintSystemAccountMissing,
		slog.String("link", failure.Link))
}

func writeProbeUnresolvedOutcome(seen *rolestack.Observed) rolestack.Outcome {
	failure, _ := errors.AsType[*natsjs.WriteProbeError](seen.Err)
	if errors.Is(failure, natsjs.ErrProbeScope) {
		return probeOutcome(
			seen,
			rolestack.ExitFailure,
			eventWriteProbeUnresolved,
			hintProbeScope,
			slog.String("link", failure.Link),
		)
	}
	return probeOutcome(seen, rolestack.ExitFailure, eventWriteProbeUnresolved, hintWriteProbeUnresolved(),
		slog.String("link", failure.Link),
		slog.Any("unresolved", failure.Unresolved))
}
