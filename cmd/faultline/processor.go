package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/query"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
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
	}
	cfg.Recovery = reader.recovery(partition.EnvRecovery, cfg.ParseRecovery)
	reader.writableDir(envCheckpointDir, cfg.CheckpointDir)
	return cfg, errors.Join(reader.errs...)
}

func (r *envReader) writableDir(name, dir string) {
	if dir == "" {
		r.require(name)
		return
	}
	if err := checkpoint.ProbeDir(dir); err != nil {
		r.fail(name, err)
	}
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

func processorStack(setup *processorSetup, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
	role := newStack(life, setup.Clock, logger)
	graph := &memgraph.Store{}
	tracing, tracer := selfTracing(&setup.Config, logger)
	conn, conns, err := connLayer(&setup.NATS, rights.ProcessorName, natsunit.PartitionWrites(), setup.Clock, life, logger)
	if err != nil {
		return nil, err
	}
	processor, err := partition.ObservedLayer(partitionConfig(&setup.Partition, setup.Clock, logger), conns, graph, life)
	if err != nil {
		return nil, err
	}
	ready := role.Readiness()
	role.Layers = []rolestack.Layer{
		tracing,
		graphAPILayer(&setup.Config, setup.Graph.APIResponseBudget, tracer, graph, ready, "", setup.Clock, logger),
		conn,
		role.StatsLayer(),
		processor,
	}
	return role, nil
}

func graphAPILayer(
	cfg *Config,
	responseBudget int64,
	tracer apiunit.TracerSource,
	graph *memgraph.Store,
	ready func() bool,
	otlpProbe string,
	clock rolestack.Clock,
	logger *slog.Logger,
) rolestack.Layer {
	return apiunit.Layer(&apiunit.Config{
		Address:        cfg.APIAddr,
		OTLPProbe:      otlpProbe,
		ResponseBudget: responseBudget,
		Tracer:         tracer,
		Logger:         logger,
	}, apiunit.WithProbes(ready, graphRoutes(graph, responseBudget, clock, logger)))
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

func graphRoutes(graph *memgraph.Store, responseBudget int64, clock rolestack.Clock, logger *slog.Logger) apiunit.MuxRoutes {
	return func(tracer trace.TracerProvider) (*http.ServeMux, error) {
		options := connectapi.DefaultOptions(logger, clock)
		options.TracerProvider = tracer
		options.ResponseBudget = responseBudget
		mux, err := connectapi.NewMux(graphservice.NewHandler(query.NewGetGraph(graph), logger), &options)
		if err != nil {
			return nil, fmt.Errorf("build api: %w", err)
		}
		return mux, nil
	}
}
