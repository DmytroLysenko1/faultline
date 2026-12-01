package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	stageConnWriteProbe       = "conn/write_probe"
	eventWriteNotDenied       = "nats.write_not_denied"
	eventWriteProbeUnresolved = "nats.write_probe_unresolved"
	eventInboxPrefixDenied    = "nats.inbox_prefix_denied"
	hintInboxPrefixDenied     = "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	hintWriteNotDenied = "the NATS user of this link may write to the listed subjects of the token bucket; " +
		"deny them to the role (every stream and account JetStream API call on it), " +
		"or set NATS_WRITE_PROBE=warn to start with a warning"
	hintSilentProbe = "NATS did not answer the write probe on this link within "
	hintProbeAccess = "the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
	hintProbeScope = "NATS did not name the account of the user of this link; " + hintProbeAccess
)

func hintWriteProbeUnresolved() string {
	return hintSilentProbe + natsjs.ProbeBudget.String() + "; in a cluster " + hintProbeAccess
}

type writeProbeError struct {
	link       string
	open       []string
	unresolved []string
	prefix     string
	err        error
}

func (e *writeProbeError) Error() string {
	return "link " + e.link + ": " + e.err.Error()
}

func (e *writeProbeError) Unwrap() error {
	return e.err
}

func (u *connUnit) guards(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
	return tokens.RoleGuards(scope, u.apiPrefix)
}

func (u *connUnit) probeLink(ctx context.Context, link *natsjs.Link) (natsjs.WriteProbe, error) {
	budget, cancel := context.WithTimeout(ctx, natsjs.ProbeBudget)
	defer cancel()
	probe, err := natsjs.ProbeLink(budget, link, u.guards)
	if err != nil {
		return probe, fmt.Errorf("probe writes: %w", err)
	}
	return probe, nil
}

func (u *connUnit) probeAll(ctx context.Context) error {
	for _, link := range u.conn.Links() {
		if err := u.probeOne(ctx, link); err != nil {
			return err
		}
	}
	return nil
}

func (u *connUnit) probeOne(ctx context.Context, link *natsjs.Link) error {
	probe, err := u.probeLink(ctx, link)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return &stageError{
			stage: stageConnWriteProbe,
			err:   ctx.Err(),
		}
	}
	failure := u.probeFailure(link, probe, err)
	if u.stopsStart(failure) {
		return &stageError{
			stage: stageConnWriteProbe,
			err:   failure,
		}
	}
	u.warnProbe(ctx, failure)
	return nil
}

func (u *connUnit) probeFailure(link *natsjs.Link, probe natsjs.WriteProbe, err error) *writeProbeError {
	return &writeProbeError{
		link:       link.Role,
		open:       probe.Open,
		unresolved: probe.Unresolved,
		prefix:     u.options.InboxPrefix,
		err:        err,
	}
}

func (u *connUnit) stopsStart(err error) bool {
	return u.probeMode == probeEnforce || errors.Is(err, natsjs.ErrInboxPrefixDenied)
}

func (u *connUnit) warnProbe(ctx context.Context, failure *writeProbeError) {
	if errors.Is(failure, natsjs.ErrWriteNotDenied) {
		u.logger.WarnContext(ctx, eventWriteNotDenied, "link", failure.link, "open", failure.open)
		return
	}
	u.logger.WarnContext(ctx, eventWriteProbeUnresolved, "link", failure.link, "unresolved", failure.unresolved,
		"error", failure.err)
}

func (u *connUnit) guardLink(ctx context.Context, link *natsjs.Link) {
	probe, err := u.probeLink(ctx, link)
	name := link.Role
	if errors.Is(err, natsjs.ErrInboxPrefixDenied) {
		u.logger.ErrorContext(ctx, eventInboxPrefixDenied, "link", name, "prefix", u.options.InboxPrefix,
			"hint", hintInboxPrefixDenied)
		return
	}
	if err == nil || errors.Is(err, natsjs.ErrWriteNotDenied) {
		u.reportOpen(ctx, name, probe.Open)
		return
	}
	if ctx.Err() != nil {
		return
	}
	u.logger.WarnContext(ctx, eventWriteProbeUnresolved, "link", name, "unresolved", probe.Unresolved, "error", err)
}

func (u *connUnit) reportOpen(ctx context.Context, name string, open []string) {
	if len(open) == 0 {
		return
	}
	u.logger.Log(ctx, u.openLevel(), eventWriteNotDenied, "link", name, "open", open)
}

func (u *connUnit) openLevel() slog.Level {
	if u.probeMode == probeWarn {
		return slog.LevelWarn
	}
	return slog.LevelError
}

func probeExitRules() []exitRule {
	return []exitRule{
		{
			applies: inboxPrefixDenied,
			outcome: inboxPrefixDeniedOutcome,
		},
		{
			applies: writeNotDenied,
			outcome: writeNotDeniedOutcome,
		},
		{
			applies: writeProbeUnresolved,
			outcome: writeProbeUnresolvedOutcome,
		},
	}
}

func inboxPrefixDenied(seen *observed) bool {
	failure, found := errors.AsType[*writeProbeError](seen.err)
	return found && errors.Is(failure, natsjs.ErrInboxPrefixDenied)
}

func inboxPrefixDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*writeProbeError](seen.err)
	return probeOutcome(seen, exitConfig, eventInboxPrefixDenied,
		slog.String("link", failure.link),
		slog.String("prefix", failure.prefix),
		slog.String("hint", hintInboxPrefixDenied))
}

func writeNotDenied(seen *observed) bool {
	failure, found := errors.AsType[*writeProbeError](seen.err)
	return found && errors.Is(failure, natsjs.ErrWriteNotDenied)
}

func writeProbeUnresolved(seen *observed) bool {
	_, found := errors.AsType[*writeProbeError](seen.err)
	return found
}

func writeNotDeniedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*writeProbeError](seen.err)
	return probeOutcome(seen, exitConfig, eventWriteNotDenied,
		slog.String("link", failure.link),
		slog.Any("open", failure.open),
		slog.String("hint", hintWriteNotDenied))
}

func writeProbeUnresolvedOutcome(seen *observed) exitOutcome {
	failure, _ := errors.AsType[*writeProbeError](seen.err)
	if errors.Is(failure, natsjs.ErrProbeScope) {
		return probeOutcome(seen, exitFailure, eventWriteProbeUnresolved,
			slog.String("link", failure.link),
			slog.String("hint", hintProbeScope))
	}
	return probeOutcome(seen, exitFailure, eventWriteProbeUnresolved,
		slog.String("link", failure.link),
		slog.Any("unresolved", failure.unresolved),
		slog.String("hint", hintWriteProbeUnresolved()))
}

func probeOutcome(seen *observed, code int, event string, attrs ...slog.Attr) exitOutcome {
	return exitOutcome{
		code:   code,
		state:  stateAborting,
		reason: reasonStartFailed,
		level:  slog.LevelError,
		event:  event,
		attrs:  append(stageAttrs(seen, seen.err), attrs...),
	}
}
