package natsexit

import (
	"errors"
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
)

const (
	eventPayloadLimit  = "nats.payload_limit"
	eventTopologyDrift = "nats.topology_drift"
	hintMaxPayload     = "raise max_payload on the NATS server to the need the error names"
	hintTopologyDrift  = "run faultline provision; immutable fields — runbook streams: changing partitions or replicas"
)

func Rules(inboxPrefixEnv string) []rolestack.Rule {
	return slices.Clip(slices.Concat(authRules(inboxPrefixEnv), probeRules(inboxPrefixEnv), []rolestack.Rule{
		{
			Applies: payloadLimited,
			Outcome: payloadLimitOutcome,
		},
		{
			Applies: drifted,
			Outcome: topologyDriftOutcome,
		},
	}))
}

func outcomeOf(rules []rolestack.Rule, stage string, err error) (rolestack.Outcome, bool) {
	return rolestack.RuleOutcome(rules, &rolestack.Observed{
		Err:   err,
		Stage: stage,
	})
}

func payloadLimited(seen *rolestack.Observed) bool {
	return errors.Is(seen.Err, natsjs.ErrPayloadLimit)
}

func payloadLimitOutcome(seen *rolestack.Observed) rolestack.Outcome {
	return probeOutcome(seen, rolestack.ExitConfig, eventPayloadLimit, hintMaxPayload)
}

func drifted(seen *rolestack.Observed) bool {
	drift := errors.Is(seen.Err, natsjs.ErrStreamDrift) ||
		errors.Is(seen.Err, checkpoint.ErrBucketDrift) ||
		errors.Is(seen.Err, lease.ErrBucketDrift)
	return drift && rolestack.StartFailed(seen)
}

func topologyDriftOutcome(seen *rolestack.Observed) rolestack.Outcome {
	return probeOutcome(
		seen,
		rolestack.ExitConfig,
		eventTopologyDrift,
		hintTopologyDrift,
		slog.String("diff", driftDiff(seen.Err)),
	)
}

func driftDiff(err error) string {
	if drift, found := errors.AsType[*natsjs.DriftError](err); found {
		return drift.Error()
	}
	return err.Error()
}

func probeOutcome(seen *rolestack.Observed, code rolestack.ExitCode, event, hint string, attrs ...slog.Attr) rolestack.Outcome {
	outcome := rolestack.FailureOutcome(seen, rolestack.ReasonStartFailed, seen.Err)
	outcome.Code = code
	outcome.Event = event
	outcome.Attrs = append(outcome.Attrs, attrs...)
	outcome.Hint = hint
	return outcome
}
