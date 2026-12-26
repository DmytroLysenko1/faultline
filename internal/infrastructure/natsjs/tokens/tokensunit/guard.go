package tokensunit

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

type timeSource interface {
	Now() time.Time
}

const (
	LayerDirectory       = "directory"
	StageAwaitTokens     = "directory/await_tokens"
	EventTokenWaitPrefix = "tokens."

	componentDirectory = "directory"
	stageAuthenticator = "directory/authenticator"

	maxStaleness = 45 * time.Second
	openBudget   = 10 * time.Second
	stopGrace    = 100 * time.Millisecond
)

var ErrNotStarted = errors.New("token directory has not started")

type connSource interface {
	Conn() *natsjs.Conn
}

type Config struct {
	Tenant    string
	APIPrefix natsjs.APIPrefix
	Clock     timeSource
	Logger    *slog.Logger
}

type guarded struct {
	directory     *tokens.Directory
	authenticator *ingestauth.Authenticator
}

type Guard struct {
	Options tokens.DirectoryOptions
	tenant  string
	source  connSource
	phases  rolestack.PhaseLog
	refresh refresh
	started atomic.Pointer[guarded]
}

type refresh struct {
	sup    rolestack.Supervisor
	cancel context.CancelFunc
}

func DirectoryLayer(source connSource, config *Config, phases rolestack.PhaseLog) (rolestack.Layer, *Guard) {
	guard := &Guard{
		Options: directoryOptions(config),
		tenant:  config.Tenant,
		source:  source,
		phases:  phases,
	}
	layer := guard.layer()
	return layer, guard
}

func directoryOptions(config *Config) tokens.DirectoryOptions {
	options := tokens.DefaultDirectoryOptions()
	options.Logger = config.Logger
	options.Clock = config.Clock
	options.APIPrefix = config.APIPrefix
	return options
}

func (g *Guard) layer() rolestack.Layer {
	return rolestack.Layer{
		Name:          LayerDirectory,
		Unit:          g,
		Components:    []string{componentDirectory},
		StopBudget:    stopGrace,
		Alerts:        selfalert.TokenRules(),
		Sample:        g.sample,
		Contributions: contributions,
	}
}

func contributions() []membudget.Contribution {
	return []membudget.Contribution{
		{
			Name:  "token directory",
			Bytes: tokens.SnapshotHeap,
		},
	}
}

func (g *Guard) Start(ctx context.Context, sup rolestack.Supervisor) error {
	directory, err := g.awaitTokens(ctx)
	if err != nil {
		return err
	}
	built, err := g.build(directory)
	if err != nil {
		return err
	}
	g.started.Store(built)
	g.refresh.spawn(ctx, sup, built.directory.Run)
	return nil
}

func (r *refresh) spawn(ctx context.Context, sup rolestack.Supervisor, run func(ctx context.Context) error) {
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r.sup = sup
	r.cancel = cancel
	sup.Spawn(componentDirectory, func() error {
		return run(runCtx)
	})
}

func (r *refresh) stop(ctx context.Context) error {
	if r.cancel == nil {
		return nil
	}
	r.cancel()
	return ctxtime.AwaitExit(ctx, r.sup, componentDirectory)
}

func (g *Guard) build(directory *tokens.Directory) (*guarded, error) {
	authenticator, err := g.authenticatorOf(directory)
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageAuthenticator,
			Err:   err,
		}
	}
	return &guarded{
		directory:     directory,
		authenticator: authenticator,
	}, nil
}

func (g *Guard) authenticatorOf(directory *tokens.Directory) (*ingestauth.Authenticator, error) {
	return ingestauth.NewAuthenticator(directory, g.Options.Clock, ingestauth.Policy{
		Tenant:       g.tenant,
		MaxStaleness: maxStaleness,
		CheckHorizon: g.Options.Horizon(),
	})
}

func (g *Guard) awaitTokens(ctx context.Context) (*tokens.Directory, error) {
	conn := g.source.Conn()
	wait := rolestack.NewStreamWait(rolestack.NoHint)
	for {
		directory, err := g.openOnce(ctx, conn, wait)
		if err != nil {
			return nil, &rolestack.StageError{
				Stage: StageAwaitTokens,
				Err:   err,
				Hint:  tokens.Hint(err),
			}
		}
		if directory != nil {
			return directory, nil
		}
	}
}

func (g *Guard) openOnce(ctx context.Context, conn *natsjs.Conn, wait *rolestack.StreamWait) (*tokens.Directory, error) {
	directory, err := g.open(ctx, conn)
	if err == nil {
		return directory, nil
	}
	return nil, streamwait.Retried(ctx, g.waits(), wait, err, waitReasonOf, g.Options.RetryEvery)
}

func (g *Guard) open(ctx context.Context, conn *natsjs.Conn) (*tokens.Directory, error) {
	openCtx, cancel := context.WithTimeout(ctx, openBudget)
	defer cancel()
	return tokens.OpenDirectory(openCtx, conn, new(g.Options))
}

func (g *Guard) waits() rolestack.WaitLog {
	return rolestack.WaitLog{
		State:  rolestack.StateWaitingTokens,
		Prefix: EventTokenWaitPrefix,
		Phases: g.phases,
		Logger: g.Options.Logger,
		Clock:  g.Options.Clock,
	}
}

func (g *Guard) Stop(ctx context.Context) error {
	return g.refresh.stop(ctx)
}

func (g *Guard) Authenticator() (*ingestauth.Authenticator, error) {
	built := g.started.Load()
	if built == nil {
		return nil, ErrNotStarted
	}
	return built.authenticator, nil
}

func (g *Guard) TokensGroup(_ context.Context) slog.Attr {
	return tokensGroup(new(g.started.Load().directory.Stats()), g.Options.Clock.Now())
}

func tokensGroup(stats *tokens.DirectoryStats, now time.Time) slog.Attr {
	counters := []slog.Attr{
		slog.Int("grants", stats.Tokens),
		slog.Uint64("checks", stats.Checks),
		slog.Uint64("check_failures", stats.CheckFailures),
		slog.Uint64("leaderless_checks", stats.LeaderlessChecks),
		slog.Uint64("quorumless_checks", stats.QuorumlessChecks),
		slog.Uint64("regressed_checks", stats.RegressedChecks),
		slog.Uint64("drifted_checks", stats.DriftedChecks),
		slog.Uint64("rereads", stats.Rereads),
		slog.Uint64("reread_failures", stats.RereadFailures),
		slog.Float64("reread_seconds", stats.RereadDuration.Seconds()),
		slog.Uint64("invalid_entries", stats.InvalidEntries),
		slog.Uint64("mass_revokes", stats.MassRevokes),
		slog.Uint64("epoch_changes", stats.EpochChanges),
		slog.Uint64("last_sequence", stats.LastSequence),
		slog.Bool("regressed", stats.Regressed),
		slog.Bool("revoke_blocked", stats.RevokeBlocked),
		slog.Bool("config_drift", stats.ConfigDrift),
	}
	ages := slices.Concat(
		ageAttr("config_age_seconds", stats.ConfigReadAt, now),
		ageAttr("state_age_seconds", stats.StateReadAt, now),
	)
	return slog.Attr{
		Key:   "tokens",
		Value: slog.GroupValue(slices.Concat(counters, ages)...),
	}
}

func ageAttr(name string, checkedAt, now time.Time) []slog.Attr {
	if checkedAt.IsZero() {
		return nil
	}
	return []slog.Attr{
		slog.Float64(name, now.Sub(checkedAt).Seconds()),
	}
}

func (g *Guard) sample(ctx context.Context, sample *selfalert.Sample) {
	built := g.started.Load()
	fresh := built.authenticator.Fresh(ctx)
	fillSample(sample, new(built.directory.Stats()), fresh, built.authenticator.Recent)
}

func fillSample(sample *selfalert.Sample, stats *tokens.DirectoryStats, fresh bool, recent func(at time.Time) bool) {
	sample.Tokens = &selfalert.Tokens{
		Stale: !fresh,
	}
	if fresh {
		sample.TokenGrants = &selfalert.TokenGrants{
			MassRevokes: stats.MassRevokes,
		}
	}
	if recent(stats.ConfigReadAt) {
		sample.TokenBucket = &selfalert.TokenBucket{
			RevokeBlocked: stats.RevokeBlocked,
			Drifted:       stats.ConfigDrift,
		}
	}
	if recent(stats.StateReadAt) {
		sample.TokenEpoch = &selfalert.TokenEpoch{
			Regressed: stats.Regressed,
			Changes:   stats.EpochChanges,
		}
	}
}
