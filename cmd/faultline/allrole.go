package main

import (
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	defaultAllSketchEntries = 2 << 20
	defaultAllTombstoneTTL  = 15 * time.Second
	defaultAllConnections   = 4
)

type allSetup struct {
	Config    Config
	Ingest    ingestConfig
	NATS      natsConfig
	Graph     graphConfig
	Journal   journal.Options
	Partition partitionConfig
	Clock     rolestack.Clock
}

func allRole() roleRecipe[allSetup] {
	return roleRecipe[allSetup]{
		Load: loadAll,
		Level: func(setup *allSetup) slog.Level {
			return setup.Config.LogLevel
		},
		Build: allStack,
	}
}

func allDefaults(lookup lookupFunc) lookupFunc {
	return withDefaults(lookup, map[string]string{
		envSketchEntries:   strconv.Itoa(defaultAllSketchEntries),
		envTombstoneTTL:    defaultAllTombstoneTTL.String(),
		envOTLPConnections: strconv.Itoa(defaultAllConnections),
	})
}

func loadAll(current *process, roleClock rolestack.Clock) (allSetup, error) {
	base, baseErr := loadBase(current, roleClock, rolePrefixes()...)
	publish, publishErr := loadPublish(current.Lookup)
	graph, partition, processingErr := loadProcessing(current.Lookup, allDefaults(current.Lookup), &base)
	ingest, ingestErr := loadIngest(allDefaults(current.Lookup), base.Config.OTLPAddr)
	if err := errors.Join(baseErr, publishErr, processingErr, ingestErr); err != nil {
		return allSetup{}, err
	}
	return allSetup{
		Config:    base.Config,
		Ingest:    ingest,
		NATS:      base.NATS,
		Graph:     graph,
		Journal:   journalOptions(&base, &publish, roleClock),
		Partition: partition,
		Clock:     roleClock,
	}, nil
}

func allStack(setup *allSetup, life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
	role := newStack(life, setup.Clock, logger)
	graph := &memgraph.Store{}
	tracing, tracer := selfTracing(&setup.Config, logger)
	conn, conns, err := connLayer(&setup.NATS, rights.AllName, allWrites(), setup.Clock, life, logger)
	if err != nil {
		return nil, err
	}
	publishing, journals := journalLayer(conns, &setup.Journal, life, logger)
	guard, taps := directoryLayer(conns, setup.Journal.Tenant, setup.NATS.APIPrefix, setup.Clock, life, logger)
	ready := role.Readiness()
	role.Layers = []rolestack.Layer{
		tracing,
		graphAPILayer(
			&setup.Config,
			setup.Graph.APIResponseBudget,
			tracer,
			graph,
			ready,
			setup.Config.OTLPAddr,
			setup.Clock,
			logger,
		),
		conn,
		role.StatsLayer(),
		observedPartition(&setup.Partition, conns, graph, setup.Clock, life, logger),
		guard,
		publishing,
		otlpLayer(&setup.Config, setup.Ingest, journals, taps, setup.Clock, logger),
	}
	return role, nil
}

func allWrites() []natsunit.Write {
	return append(natsunit.JournalWrites(), natsunit.PartitionWrites()...)
}
