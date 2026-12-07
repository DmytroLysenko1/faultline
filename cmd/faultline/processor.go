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
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	commandProcessor = "processor"

	envFeedMaxBytes       = "FEED_MAX_BYTES"
	envCheckpointInterval = "CHECKPOINT_INTERVAL"
	envCheckpointDir      = "CHECKPOINT_DIR"
	envRecovery           = "CHECKPOINT_RECOVERY"

	defaultFeedMaxBytes       = 64 * size.MiB
	minFeedMaxBytes           = 48 * size.MiB
	maxFeedMaxBytes           = 512 * size.MiB
	defaultCheckpointInterval = 10 * time.Second
	minCheckpointInterval     = time.Second
	maxCheckpointInterval     = time.Minute
	processorMaxPending       = 200_000
)

type processorSetup struct {
	Config    Config
	NATS      natsConfig
	Graph     graphConfig
	Partition partition.Options
	Clock     rolestack.Clock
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

func loadProcessor(current *process, roleClock rolestack.Clock) (processorSetup, error) {
	return loadProcessorRequiring(current, roleClock, rolePrefixes()...)
}

func loadProcessorRequiring(current *process, roleClock rolestack.Clock, prefixes ...string) (processorSetup, error) {
	base, baseErr := loadBase(current, roleClock, prefixes...)
	graph, partition, processingErr := loadProcessing(current.Lookup, processorDefaults(current.Lookup), &base)
	if err := errors.Join(baseErr, processingErr); err != nil {
		return processorSetup{}, err
	}
	return processorSetup{
		Config:    base.Config,
		NATS:      base.NATS,
		Graph:     graph,
		Partition: partition,
		Clock:     roleClock,
	}, nil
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
		FeedMaxBytes: reader.size(envFeedMaxBytes, defaultFeedMaxBytes, minFeedMaxBytes, maxFeedMaxBytes),
		CheckpointInterval: reader.duration(
			envCheckpointInterval,
			defaultCheckpointInterval,
			minCheckpointInterval,
			maxCheckpointInterval,
		),
		CheckpointDir: reader.path(envCheckpointDir),
		RecoveryEnv:   envRecovery,
	}
	cfg.Recovery = reader.recovery(envRecovery, cfg.ParseRecovery)
	return cfg, errors.Join(reader.errs...)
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
	Name      string
	Writes    []natsunit.Write
	OTLPProbe string
}

func processorStack(setup *processorSetup, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
	role, _, err := processingStack(setup, processingRole{
		Name:   rights.ProcessorName,
		Writes: natsunit.PartitionWrites(),
	}, life, logger)
	return role, err
}

func processingStack(
	setup *processorSetup,
	kind processingRole,
	life *rolestack.Lifecycle,
	logger *slog.Logger,
) (*rolestack.Stack, *natsunit.Conns, error) {
	role := newStack(life, setup.Clock, logger)
	graph := &memgraph.Store{}
	tracing, tracer := selfTracing(&setup.Config, logger)
	conn, conns, err := connLayer(&setup.NATS, kind.Name, kind.Writes, setup.Clock, life, logger)
	if err != nil {
		return nil, nil, err
	}
	ready := role.Readiness()
	partitionOptions := partitionConfig(&setup.Partition, setup.Clock, logger)
	processor, processorErr := partition.ObservedLayer(partitionOptions, conns, graph, life)
	api, apiErr := graphAPILayer(&setup.Config, &setup.Graph, tracer, graph, ready, kind.OTLPProbe, setup.Clock, logger)
	if err := errors.Join(processorErr, apiErr); err != nil {
		return nil, nil, fieldRefusal(err)
	}
	front := &frontLayers{
		Tracing: tracing,
		API:     api,
		Conn:    conn,
	}
	role.Layers = roleLayers(role, front, processor)
	return role, conns, nil
}

func graphAPILayer(
	cfg *Config,
	limits *graphConfig,
	tracer apiunit.TracerSource,
	graph *memgraph.Store,
	ready func() bool,
	otlpProbe string,
	clock rolestack.Clock,
	logger *slog.Logger,
) (rolestack.Layer, error) {
	return apiunit.GraphLayer(&apiunit.Config{
		Address:        cfg.APIAddr,
		OTLPProbe:      otlpProbe,
		ResponseBudget: limits.APIResponseBudget,
		Tracer:         tracer,
		Logger:         logger,
	}, &apiunit.Graph{
		Service:  graphservice.NewHandler(query.NewGetGraph(graph), logger),
		Ready:    ready,
		Clock:    clock,
		MaxNodes: limits.Topology.MaxNodes,
		MaxEdges: limits.Topology.MaxEdges,
	})
}

func partitionConfig(options *partition.Options, clock rolestack.Clock, logger *slog.Logger) *partition.Config {
	return &partition.Config{
		Options:            *options,
		MaxFootprint:       otlp.MaxBatchFootprint(),
		MaxSpansPerRequest: otlp.MaxSpansPerRequest,
		Clock:              clock,
		Logger:             logger,
	}
}
