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
	linkPublish               = "publish"
	linkFeed                  = "feed"
	linkControl               = "control"
	hintWriteNotDenied        = "the NATS user of this link may write to the listed subjects of the token bucket; " +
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
	err        error
}

func (e *writeProbeError) Error() string {
	return "link " + e.link + ": " + e.err.Error()
}

func (e *writeProbeError) Unwrap() error {
	return e.err
}

type probedLink struct {
	name string
	link *natsjs.Link
}

func linksOf(conn *natsjs.Conn) []probedLink {
	return []probedLink{
		{
			name: linkPublish,
			link: conn.Publish,
		},
		{
			name: linkFeed,
			link: conn.Feed,
		},
		{
			name: linkControl,
			link: conn.Control,
		},
	}
}

func guardTargets(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
	return tokens.GuardTargets(scope)
}

func probeLink(ctx context.Context, link *natsjs.Link) (natsjs.WriteProbe, error) {
	budget, cancel := context.WithTimeout(ctx, natsjs.ProbeBudget)
	defer cancel()
	probe, err := natsjs.ProbeLink(budget, link, guardTargets)
	if err != nil {
		return probe, fmt.Errorf("probe writes: %w", err)
	}
	return probe, nil
}

func (u *connUnit) probeAll(ctx context.Context) error {
	for _, probed := range linksOf(u.conn) {
		if err := u.probeOne(ctx, probed); err != nil {
			return err
		}
	}
	return nil
}

func (u *connUnit) probeOne(ctx context.Context, probed probedLink) error {
	probe, err := probeLink(ctx, probed.link)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return &stageError{
			stage: stageConnWriteProbe,
			err:   ctx.Err(),
		}
	}
	failure := &writeProbeError{
		link:       probed.name,
		open:       probe.Open,
		unresolved: probe.Unresolved,
		err:        err,
	}
	if u.probeMode == probeEnforce {
		return &stageError{
			stage: stageConnWriteProbe,
			err:   failure,
		}
	}
	u.warnProbe(ctx, failure)
	return nil
}

func (u *connUnit) warnProbe(ctx context.Context, failure *writeProbeError) {
	if errors.Is(failure, natsjs.ErrWriteNotDenied) {
		u.logger.WarnContext(ctx, eventWriteNotDenied, "link", failure.link, "open", failure.open)
		return
	}
	u.logger.WarnContext(ctx, eventWriteProbeUnresolved, "link", failure.link, "unresolved", failure.unresolved,
		"error", failure.err)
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
