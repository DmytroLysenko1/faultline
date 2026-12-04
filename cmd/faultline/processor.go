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
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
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
	Partition partitionConfig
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

func loadProcessing(lookup, graphLookup lookupFunc, base *roleBase) (graphConfig, partitionConfig, error) {
	graph, graphErr := loadGraph(graphLookup)
	partition, partitionErr := loadPartition(lookup)
	partition.Instance = base.NATS.Instance
	partition.Streams = base.Streams
	partition.Limits = graph.Topology
	partition.RulesHash = base.Rules.Hash
	partition.IdleAfter = graph.IdleAfter
	partition.RestoreBudget = restoreBudget(graph.Topology.WorstCheckpointBytes())
	return graph, partition, errors.Join(graphErr, partitionErr)
}

func processorDefaults(lookup lookupFunc) lookupFunc {
	return withDefaults(lookup, map[string]string{
		envPairingMaxPending: strconv.Itoa(processorMaxPending),
	})
}

func loadPartition(lookup lookupFunc) (partitionConfig, error) {
	reader := newEnvReader(lookup)
	cfg := partitionConfig{
		FeedMaxBytes: reader.size(envFeedMaxBytes, defaultFeedMaxBytes, minFeedMaxBytes, maxFeedMaxBytes),
		CheckpointInterval: reader.duration(
			envCheckpointInterval,
			defaultCheckpointInterval,
			minCheckpointInterval,
			maxCheckpointInterval,
		),
		CheckpointDir: reader.path(envCheckpointDir),
		Recovery:      reader.recovery(envCheckpointRecovery),
	}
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

func (r *envReader) recovery(name string) *processing.DiscardTarget {
	raw, set := r.value(name)
	if !set {
		return nil
	}
	target, err := parseRecovery(raw, 0)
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
	ready := role.Readiness()
	role.Layers = []rolestack.Layer{
		tracing,
		graphAPILayer(&setup.Config, setup.Graph.APIResponseBudget, tracer, graph, ready, "", setup.Clock, logger),
		conn,
		role.StatsLayer(),
		observedPartition(&setup.Partition, conns, graph, setup.Clock, life, logger),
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

func observedPartition(
	cfg *partitionConfig,
	source *natsunit.Conns,
	graph *memgraph.Store,
	clock rolestack.Clock,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) rolestack.Layer {
	observed, part := partitionLayer(cfg, source, graph, clock, phases, logger)
	observed.Contributions = constant(partitionContributions(cfg))
	observed.Thresholds = processing.Thresholds(&cfg.Limits, cfg.IdleAfter)
	observed.StatsGroups = part.statsGroups
	observed.Sample = part.sample
	return observed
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

func partitionContributions(cfg *partitionConfig) []membudget.Contribution {
	view := cfg.Limits.ViewHeapBytes()
	return []membudget.Contribution{
		{
			Name:  "feed credit and pull",
			Bytes: cfg.FeedMaxBytes + feedPullMaxBytes + natsjs.MaxMessageBytes,
		},
		{
			Name:  "pairing, graph and traffic",
			Bytes: cfg.Limits.WorstCaseHeapBytes(),
		},
		{
			Name:  "snapshots",
			Bytes: (memgraph.HeldSnapshots + processing.HeldSnapshots) * view,
		},
		{
			Name:  "batch apply",
			Bytes: topology.ApplyHeapBytes(otlp.MaxSpansPerRequest),
		},
		{
			Name:  "checkpoint",
			Bytes: checkpoint.WorstHeapBytes() + cfg.Limits.CheckpointIndexBytes(),
		},
	}
}
