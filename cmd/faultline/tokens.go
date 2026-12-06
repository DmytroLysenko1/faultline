package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const commandTokens = "tokens"

func tokensCommand(current *process) int {
	signal.Ignore(syscall.SIGPIPE)
	commandClock := clock.System{}
	request, err := parseTokens(current, commandClock)
	if err != nil {
		return fail(current.Stderr, asConfigError(err))
	}
	ctx, stopSignals := signalNotify(context.Background())
	defer stopSignals()
	code, refusal := tokensrun.Run(ctx, &request, &tokensrun.Config{
		Stdout:         current.Stdout,
		Stderr:         current.Stderr,
		Clock:          commandClock,
		Random:         rand.Reader,
		InboxPrefixEnv: envNATSInboxPrefix,
	})
	return exitWith(current.Stderr, code, refusal)
}

func parseTokens(current *process, commandClock rolestack.Clock) (tokensrun.Request, error) {
	return tokensrun.Parse(current.Args[1:], &tokensrun.Env{
		Replicas: func() (int, error) {
			streams, err := loadStreams(current.Lookup)
			return streams.Replicas, err
		},
		Tenant: func() (string, error) {
			reader := newEnvReader(current.Lookup)
			tenant := reader.tenant(envTenant)
			return tenant, errors.Join(reader.errs...)
		},
		NATS: func() (natsjs.ConnSettings, error) {
			nats, err := loadNATS(current.Lookup, current.Hostname, commandClock)
			return nats.Settings.WithLogger(roleLogger(current.Stderr, slog.LevelWarn)), err
		},
		Terminal: current.Stdout,
	})
}
