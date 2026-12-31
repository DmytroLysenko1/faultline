package main

import (
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	commandProcessor = "processor"

	envFeedMaxBytes       = "FEED_MAX_BYTES"
	envCheckpointInterval = "CHECKPOINT_INTERVAL"
	envCheckpointDir      = "CHECKPOINT_DIR"
	envRecovery           = "CHECKPOINT_RECOVERY"

	defaultFeedMaxBytes       = 64 * size.MiB
	defaultCheckpointInterval = 10 * time.Second
	processorMaxPending       = 200_000
)

type processorSetup struct {
	Config    Config
	NATS      natsConfig
	Graph     graphConfig
	Partition partition.Options
	Clock     timeSource
}

func processorRole() roleRecipe[processorSetup] {
	return roleRecipe[processorSetup]{
		Load: loadProcessor,
		Level: func(setup *processorSetup) slog.Level {
			return setup.Config.LogLevel
		},
		Build: processorStack,
	}
}

func loadProcessor(current *process, roleClock timeSource) (processorSetup, error) {
	return loadProcessorRequiring(current, roleClock, rolePrefixes()...)
}

func loadProcessorRequiring(current *process, roleClock timeSource, prefixes ...string) (processorSetup, error) {
	base, baseErr := loadBase(current, roleClock, prefixes...)
	graph, partition, processingErr := loadProcessing(current.Lookup, processorDefaults(current.Lookup), &base)
	return processorSetup{
		Config:    base.Config,
		NATS:      base.NATS,
		Graph:     graph,
		Partition: partition,
		Clock:     roleClock,
	}, errors.Join(baseErr, processingErr)
}

func loadProcessing(lookup, graphLookup lookupFunc, base *roleBase) (graphConfig, partition.Options, error) {
	graph, graphErr := loadGraph(graphLookup)
	options, partitionErr := loadPartition(lookup)
	options.Instance = base.NATS.Instance
	options.Streams = base.Streams
	options.Limits = graph.Topology
	options.RulesHash = base.Rules.Hash
	options.IdleAfter = graph.IdleAfter
	return graph, options, errors.Join(graphErr, partitionErr)
}

func processorDefaults(lookup lookupFunc) lookupFunc {
	return withDefaults(lookup, map[string]string{
		envPairingMaxPending: strconv.Itoa(processorMaxPending),
	})
}

func loadPartition(lookup lookupFunc) (partition.Options, error) {
	reader := newEnvReader(lookup)
	cfg := partition.Options{
		FeedMaxBytes:       reader.rawSize(envFeedMaxBytes, defaultFeedMaxBytes),
		CheckpointInterval: reader.rawDuration(envCheckpointInterval, defaultCheckpointInterval),
		CheckpointDir:      reader.path(envCheckpointDir),
		RecoveryEnv:        envRecovery,
		SettingEnv:         fieldEnv(),
	}
	cfg.Recovery = reader.recovery(envRecovery, cfg.ParseRecovery)
	return cfg, reader.err()
}

func (r *envReader) recovery(name string, parse func(raw string) (*processing.DiscardTarget, error)) *processing.DiscardTarget {
	raw, set := r.value(name)
	if !set {
		return nil
	}
	target, err := parse(raw)
	if err != nil {
		r.fail(name, err)
		return nil
	}
	return target
}

type processingRole struct {
	Name       string
	OTLPProbes []netaddr.Listener
	Ingest     ingestBuilder
}

type ingestBuilder func(conns *natsunit.Conns, life *rolestack.Lifecycle, logger *slog.Logger) ([]rolestack.Layer, error)

func noIngest(*natsunit.Conns, *rolestack.Lifecycle, *slog.Logger) ([]rolestack.Layer, error) {
	return nil, nil
}

func processorStack(setup *processorSetup, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
	return processingStack(setup, &processingRole{
		Name:   rights.ProcessorName,
		Ingest: noIngest,
	}, life, logger)
}

func processingStack(
	setup *processorSetup,
	recipe *processingRole,
	life *rolestack.Lifecycle,
	logger *slog.Logger,
) (*rolestack.Stack, error) {
	role := newStack(life, setup.Clock, logger)
	graph := &memgraph.Store{}
	tracing, tracer, tracingErr := selfTracing(&setup.Config, logger)
	conn, conns, connErr := connLayer(&setup.NATS, recipe.Name, setup.Clock, life, logger)
	partitionOptions := partitionConfig(&setup.Partition, setup.Clock, logger)
	processor, follow, processorErr := partition.ObservedLayer(partitionOptions, conns, graph, life)
	ready := role.Readiness()
	api, apiErr := graphAPILayer(&setup.Config, &setup.Graph, tracer, graph, ready, recipe.OTLPProbes, setup.Clock, logger)
	ingest, ingestErr := recipe.Ingest(conns, life, logger)
	profiles, profilesErr := profilingLayers(&setup.Config, recipe.OTLPProbes, setup.Clock, logger)
	if err := errors.Join(tracingErr, connErr, processorErr, apiErr, ingestErr, profilesErr); err != nil {
		return nil, err
	}
	tails, err := tailLayer(conns, setup.Partition.Streams, setup.Clock, follow)
	if err != nil {
		return nil, err
	}
	front := &frontLayers{
		Profiles: profiles,
		Tracing:  tracing,
		API:      api,
		Conn:     conn,
	}
	role.Layers = roleLayers(role, front, ingest, processor, tails)
	return role, nil
}

func graphAPILayer(
	cfg *Config,
	limits *graphConfig,
	tracer *selftraceunit.Unit,
	graph *memgraph.Store,
	ready func() bool,
	otlpProbes []netaddr.Listener,
	clock timeSource,
	logger *slog.Logger,
) (rolestack.Layer, error) {
	return apiunit.GraphLayer(&apiunit.Config{
		Address:        cfg.APIAddr,
		OTLPProbes:     otlpProbes,
		ResponseBudget: limits.APIResponseBudget,
		Tracer:         tracer,
		Clock:          clock,
		Logger:         logger,
	}, &apiunit.Graph{
		Service:  graphservice.NewHandler(query.NewGetGraph(graph), clock, logger),
		Ready:    ready,
		MaxNodes: limits.Topology.MaxNodes,
		MaxEdges: limits.Topology.MaxEdges,
	})
}

func partitionConfig(options *partition.Options, clock timeSource, logger *slog.Logger) *partition.Config {
	return &partition.Config{
		Options:            *options,
		MaxFootprint:       otlp.MaxBatchFootprint(),
		MaxSpansPerRequest: otlp.MaxSpansPerRequest,
		Clock:              clock,
		Logger:             logger,
	}
}
