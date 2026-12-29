package provision

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
)

const budget time.Duration = 2 * time.Minute

const (
	command               = "provision"
	eventShrunkBelowUsage = "provision.shrunk_below_usage"
	eventUsedAboveWant    = "provision.used_above_want"
	eventTimedOut         = "provision.timed_out"
	hintUseProvisioner    = "use the provisioner creds"
	hintBreak             = " — "
)

var errTimedOut = errors.New("provision ran out of its budget")

type Config struct {
	NATS           natsjs.ConnSettings
	InboxPrefixEnv string
	Topology       natsjs.Topology
	Checkpoint     *checkpoint.Options
	Lease          *lease.Options
	SizeEnvs       []string
	Logger         *slog.Logger
}

func Run(ctx context.Context, config *Config) (rolestack.ExitCode, error) {
	return runWithin(ctx, config, budget)
}

func runWithin(ctx context.Context, config *Config, within time.Duration) (rolestack.ExitCode, error) {
	err := provisionAll(ctx, config, within)
	if err == nil {
		return rolestack.ExitOK, nil
	}
	return failure(ctx, config, err)
}

func provisionAll(ctx context.Context, config *Config, within time.Duration) error {
	budgeted, cancel := context.WithTimeoutCause(ctx, within, errTimedOut)
	defer cancel()
	conn, err := natsjs.DialChecked(budgeted, config.NATS.WithLogger(config.Logger), rights.ProvisionerGuards)
	if err != nil {
		return timedOut(budgeted, err)
	}
	err = timedOut(budgeted, provisionOver(budgeted, conn, config))
	return errors.Join(err, natsexit.WarnCut(ctx, config.Logger, conn.Close(ctx)))
}

func timedOut(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) && errors.Is(context.Cause(ctx), errTimedOut) {
		return fmt.Errorf("%w: %w", errTimedOut, err)
	}
	return err
}

func provisionOver(ctx context.Context, conn *natsjs.Conn, config *Config) error {
	if err := natsjs.CheckStreamCreate(ctx, conn.Control); err != nil {
		return err
	}
	return provisionInRoom(ctx, conn, config)
}

func provisionStreamsAndBuckets(ctx context.Context, conn *natsjs.Conn, config *Config) error {
	if err := provisionStreams(ctx, conn, config.Topology, config.Logger); err != nil {
		return err
	}
	if err := provisionCheckpoints(ctx, conn, config); err != nil {
		return err
	}
	return lease.Provision(ctx, conn, config.Lease)
}

func provisionStreams(ctx context.Context, conn *natsjs.Conn, topology natsjs.Topology, logger *slog.Logger) error {
	if err := conn.EnsureTopology(ctx, topology); err != nil {
		return err
	}
	shrunk, err := conn.OverUsed(ctx, topology)
	streamwait.LogDrifts(ctx, logger, eventShrunkBelowUsage, shrunk)
	return err
}

func provisionCheckpoints(ctx context.Context, conn *natsjs.Conn, config *Config) error {
	for partition := range config.Topology.Partitions {
		overused, err := checkpoint.Provision(ctx, conn, partitionCheckpoint(config.Checkpoint, uint16(partition)))
		if err != nil {
			return err
		}
		streamwait.LogDrifts(ctx, config.Logger, eventUsedAboveWant, overused)
	}
	return nil
}

func partitionCheckpoint(template *checkpoint.Options, partition uint16) *checkpoint.Options {
	options := *template
	options.Partition = partition
	return &options
}

func failure(ctx context.Context, config *Config, err error) (rolestack.ExitCode, error) {
	return natsexit.Render(ctx, err, &natsexit.Rendering{
		Stage:          command,
		InboxPrefixEnv: config.InboxPrefixEnv,
		Rules:          failureRules(config),
		Logger:         config.Logger,
		HintBreak:      hintBreak,
	})
}

func failureRules(config *Config) []rolestack.Rule {
	return []rolestack.Rule{
		{
			Applies: createDenied,
			Outcome: createDeniedOutcome,
		},
		{
			Applies: withoutRoom,
			Outcome: withoutRoomOutcome(config.SizeEnvs),
		},
		{
			Applies: budgetSpent,
			Outcome: budgetSpentOutcome,
		},
	}
}

func createDenied(seen *rolestack.Observed) bool {
	return errors.Is(seen.Err, natsjs.ErrStreamCreateDenied)
}

func createDeniedOutcome(*rolestack.Observed) rolestack.Outcome {
	return rolestack.Outcome{
		Code: rolestack.ExitConfig,
		Hint: hintUseProvisioner,
	}
}

func budgetSpent(seen *rolestack.Observed) bool {
	return errors.Is(seen.Err, errTimedOut)
}

func budgetSpentOutcome(seen *rolestack.Observed) rolestack.Outcome {
	return rolestack.Outcome{
		Code:  rolestack.ExitFailure,
		Level: slog.LevelError,
		Event: eventTimedOut,
		Attrs: []slog.Attr{slog.String("error", seen.Err.Error())},
	}
}
