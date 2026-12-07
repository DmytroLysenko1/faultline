package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const commandTokens = "tokens"

func tokensCommand(current *process) int {
	signal.Ignore(syscall.SIGPIPE)
	admin, request, err := parseTokens(current, clock.System{})
	if err != nil {
		return fail(current.Stderr, fieldRefusal(err))
	}
	ctx, stopSignals := current.Notify(context.Background())
	defer stopSignals()
	return runTokens(ctx, current, admin, &request)
}

func runTokens(ctx context.Context, current *process, admin *tokensrun.Admin, request *tokenscli.Request) int {
	code, refusal := tokenscli.Run(ctx, request, &tokenscli.Config{
		Stdout:  current.Stdout,
		Stderr:  current.Stderr,
		Admin:   admin,
		Refusal: admin,
	})
	return exitWith(current.Stderr, code, refusal)
}

func parseTokens(current *process, commandClock rolestack.Clock) (*tokensrun.Admin, tokenscli.Request, error) {
	admin := &tokensrun.Admin{
		Random:         rand.Reader,
		Clock:          commandClock,
		Notes:          current.Stderr,
		InboxPrefixEnv: envNATSInboxPrefix,
	}
	request, err := tokenscli.Parse(current.Args[1:], &tokenscli.Env{
		Replicas: func() (int, error) {
			streams, err := loadStreams(current.Lookup)
			return streams.Replicas, asConfigError(err)
		},
		Tenant: func() (string, error) {
			reader := newEnvReader(current.Lookup)
			tenant := reader.tenant(envTenant)
			return tenant, asConfigError(errors.Join(reader.errs...))
		},
		CheckTenant: record.ValidateTenant,
		Connection: func() error {
			nats, err := loadNATS(current.Lookup, current.Hostname, commandClock)
			admin.NATS = nats.Settings.WithLogger(roleLogger(current.Stderr, slog.LevelWarn))
			return asConfigError(err)
		},
		Terminal: current.Stdout,
	})
	return admin, request, err
}
