package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const commandIngester = "ingester"

type ingesterSetup struct {
	Config  Config
	Ingest  ingestConfig
	NATS    natsConfig
	Journal journal.Options
	Clock   timeSource
}

type roleBase struct {
	Config  Config
	Rules   routerules.Loaded
	NATS    natsConfig
	Streams natsjs.Topology
}

func ingesterRole() roleRecipe[ingesterSetup] {
	return roleRecipe[ingesterSetup]{
		Load: loadIngester,
		Level: func(setup *ingesterSetup) slog.Level {
			return setup.Config.LogLevel
		},
		Build: ingesterStack,
	}
}

func loadIngester(current *process, roleClock timeSource) (ingesterSetup, error) {
	base, baseErr := loadBase(current, roleClock, rolePrefixes()...)
	publish, publishErr := loadPublish(current.Lookup)
	ingest, ingestErr := loadIngest(current.Lookup)
	return ingesterSetup{
		Config:  base.Config,
		Ingest:  ingest,
		NATS:    base.NATS,
		Journal: journalOptions(&base, &publish, roleClock),
		Clock:   roleClock,
	}, errors.Join(baseErr, publishErr, ingestErr)
}

func loadBase(current *process, roleClock timeSource, prefixes ...string) (roleBase, error) {
	cfg, rules, cfgErr := loadRoleConfig(current.Lookup)
	nats, natsErr := loadNATS(current.Lookup, current.Hostname, roleClock)
	streams, streamsErr := loadStreams(current.Lookup)
	cfg.RouteRules = rules.Rules
	return roleBase{
		Config:  cfg,
		Rules:   rules,
		NATS:    nats,
		Streams: streams,
	}, errors.Join(cfgErr, natsErr, requirePrefixes(current.Lookup, prefixes...), streamsErr)
}

func journalOptions(base *roleBase, publish *publishConfig, roleClock timeSource) journal.Options {
	return journal.Options{
		Tenant:         publish.Tenant,
		Topology:       base.Streams,
		RulesVersion:   base.Rules.Hash,
		PublishTimeout: publish.PublishTimeout,
		Clock:          roleClock,
	}
}

func loadRoleConfig(lookup lookupFunc) (Config, routerules.Loaded, error) {
	cfg, cfgErr := Load(lookup)
	rules, err := routerules.LoadFile(cfg.RouteRulesFile)
	return cfg, rules, errors.Join(cfgErr, err)
}

func ingesterStack(setup *ingesterSetup, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
	role := newStack(life, setup.Clock, logger)
	tracing, tracer, tracingErr := selfTracing(&setup.Config, logger)
	conn, conns, connErr := connLayer(&setup.NATS, rights.IngesterName, natsunit.JournalWrites(), setup.Clock, life, logger)
	api, apiErr := probesLayer(&setup.Config, role, tracer, logger)
	ingest, ingestErr := ingestLayers(setup, conns, life, logger)
	profiles, profilesErr := profilingLayers(&setup.Config, otlpProbes(&setup.Config), setup.Clock, logger)
	if err := errors.Join(tracingErr, connErr, apiErr, ingestErr, profilesErr); err != nil {
		return nil, err
	}
	tails, err := tailLayer(conns, setup.Journal.Topology, setup.Clock, nil)
	if err != nil {
		return nil, err
	}
	front := &frontLayers{
		Profiles: profiles,
		Tracing:  tracing,
		API:      api,
		Conn:     conn,
	}
	role.Layers = roleLayers(role, front, ingest, tails)
	return role, nil
}

func probesLayer(
	cfg *Config,
	role *rolestack.Stack,
	tracer *selftraceunit.Unit,
	logger *slog.Logger,
) (rolestack.Layer, error) {
	return apiunit.Layer(&apiunit.Config{
		Address:    cfg.APIAddr,
		OTLPProbes: otlpProbes(cfg),
		Tracer:     tracer,
		Logger:     logger,
	}, apiunit.WithProbes(role.Readiness(), apiunit.NoRoutes))
}

type frontLayers struct {
	Profiles []rolestack.Layer
	Tracing  rolestack.Layer
	API      rolestack.Layer
	Conn     rolestack.Layer
}

func roleLayers(
	role *rolestack.Stack,
	front *frontLayers,
	ingest []rolestack.Layer,
	work ...rolestack.Layer,
) []rolestack.Layer {
	return slices.Concat(front.Profiles, []rolestack.Layer{
		front.Tracing,
		front.API,
		front.Conn,
		role.StatsLayer(),
	}, ingest, work)
}

func ingestLayers(
	setup *ingesterSetup,
	conns *natsunit.Conns,
	life *rolestack.Lifecycle,
	logger *slog.Logger,
) ([]rolestack.Layer, error) {
	publishing, journals, journalErr := journalLayer(conns, &setup.Journal, life, logger)
	guard, taps := directoryLayer(conns, setup.Journal.Tenant, setup.NATS.APIPrefix, setup.Clock, life, logger)
	receiver, receiverErr := otlpunit.Layer(otlpConfig(&setup.Config, setup.Ingest, journals.Opened, setup.Clock, logger), taps)
	return []rolestack.Layer{
		guard,
		publishing,
		receiver,
	}, errors.Join(journalErr, receiverErr)
}

type roleRecipe[S any] struct {
	Load  func(current *process, roleClock timeSource) (S, error)
	Level func(setup *S) slog.Level
	Build func(setup *S, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error)
}

func (r roleRecipe[S]) run(current *process) int {
	role, err := prepareRole(current, r)
	if err != nil {
		return fail(current.Stderr, err)
	}
	ctx := context.Background()
	rolestack.LogVersion(ctx, role.Logger, role.Clock, loadVersion(current))
	return int(rolestack.Launch(ctx, current.Notify, role))
}

func prepareRole[S any](current *process, recipe roleRecipe[S]) (*rolestack.Stack, error) {
	setup, loadErr := recipe.Load(current, clock.System{})
	logger := roleLogger(current.Stderr, recipe.Level(&setup))
	life := rolestack.NewLifecycle(logger)
	role, buildErr := recipe.Build(&setup, life, logger)
	if err := errors.Join(loadErr, buildErr); err != nil {
		return nil, fieldRefusal(err)
	}
	if err := role.EnforceMemory(roleMemory(current), memoryPolicy()); err != nil {
		return nil, err
	}
	return role, nil
}

func withDefaults(lookup lookupFunc, defaults map[string]string) lookupFunc {
	return func(name string) (string, bool) {
		value, set := lookup(name)
		if set {
			return value, set
		}
		fallback, known := defaults[name]
		return fallback, known
	}
}

func memoryPolicy() membudget.Policy {
	return membudget.Policy{
		Default:   defaultMemoryLimit,
		PodMemory: manifestPodMemory,
	}
}

func requestedMemoryLimit(lookup lookupFunc) membudget.Requested {
	value, set := lookup(envMemoryLimit)
	return membudget.Requested{
		Value: value,
		Set:   set,
	}
}

func roleMemory(current *process) membudget.Process {
	return membudget.Process{
		Requested:      requestedMemoryLimit(current.Lookup),
		ReadCgroup:     current.ReadCgroup,
		SetMemoryLimit: current.SetMemoryLimit,
	}
}

func roleLogger(stderr io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{
		Level: level,
	}))
}

func selfTracing(cfg *Config, logger *slog.Logger) (rolestack.Layer, *selftraceunit.Unit, error) {
	return selftraceunit.Layer(selftraceunit.Config{
		Endpoint:      cfg.SelfTracingEndpoint,
		IngestAddress: cfg.OTLPAddr,
		Logger:        logger,
	})
}
