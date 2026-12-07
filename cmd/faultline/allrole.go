package main

import (
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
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
	Partition partition.Options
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
	ingest, ingestErr := loadIngest(allDefaults(current.Lookup))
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
	role, conns, processingErr := processingStack(setup.processor(), processingRole{
		Name:      rights.AllName,
		Writes:    allWrites(),
		OTLPProbe: setup.Config.OTLPAddr,
	}, life, logger)
	ingest, ingestErr := ingestLayers(setup.ingester(), conns, life, logger)
	if err := errors.Join(processingErr, ingestErr); err != nil {
		return nil, err
	}
	role.Layers = append(role.Layers, ingest...)
	return role, nil
}

func (s *allSetup) processor() *processorSetup {
	return &processorSetup{
		Config:    s.Config,
		NATS:      s.NATS,
		Graph:     s.Graph,
		Partition: s.Partition,
		Clock:     s.Clock,
	}
}

func (s *allSetup) ingester() *ingesterSetup {
	return &ingesterSetup{
		Config:  s.Config,
		Ingest:  s.Ingest,
		NATS:    s.NATS,
		Journal: s.Journal,
		Clock:   s.Clock,
	}
}

func allWrites() []natsunit.Write {
	return append(natsunit.JournalWrites(), natsunit.PartitionWrites()...)
}
