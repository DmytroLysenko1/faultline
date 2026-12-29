package partition

import (
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

type Config struct {
	Options            Options
	MaxFootprint       int64
	MaxSpansPerRequest int
	Clock              timeSource
	Logger             *slog.Logger
}

func (c *Config) Contributions() []membudget.Contribution {
	options := &c.Options
	view := options.Limits.ViewHeapBytes()
	return []membudget.Contribution{
		{
			Name:     "feed credit and pull",
			Bytes:    options.FeedMaxBytes + feedPullMaxBytes + natsjs.MaxMessageBytes,
			Remedies: options.lessFeedCredit(),
		},
		{
			Name:     "pairing, graph and traffic",
			Bytes:    options.Limits.WorstCaseHeapBytes(),
			Remedies: smallerTopology(),
		},
		{
			Name:     "snapshots",
			Bytes:    (memgraph.HeldSnapshots + processing.HeldSnapshots) * view,
			Remedies: smallerGraph(),
		},
		{
			Name:  "batch apply",
			Bytes: topology.ApplyHeapBytes(c.MaxSpansPerRequest),
		},
		{
			Name:     "checkpoint",
			Bytes:    checkpoint.WorstHeapBytes() + options.Limits.CheckpointIndexBytes(),
			Remedies: smallerGraph(),
		},
	}
}

func (cfg *Options) lessFeedCredit() []membudget.Remedy {
	return []membudget.Remedy{
		membudget.LowerTo(FieldFeedMaxBytes, membudget.Share{
			Bytes: cfg.FeedMaxBytes,
			Least: MinFeedMaxBytes,
		}),
	}
}

func smallerTopology() []membudget.Remedy {
	lower, raise := topology.HeapFields()
	return []membudget.Remedy{
		membudget.Lower(lower...),
		membudget.Raise(raise...),
	}
}

func SmallerStreams() []membudget.Remedy {
	return append([]membudget.Remedy{membudget.Lower(natsjs.FieldStreamSize)}, smallerTopology()...)
}

func smallerGraph() []membudget.Remedy {
	return []membudget.Remedy{
		membudget.Lower(topology.GraphHeapFields()...),
	}
}

func (c *Config) feed(epoch uint64, wallClock timeSource) *feed.Options {
	return &feed.Options{
		Topology:     c.Options.Streams,
		Partition:    c.Options.Partition,
		Epoch:        epoch,
		MaxBytes:     c.Options.FeedMaxBytes,
		MaxFootprint: c.MaxFootprint,
		PullMaxBytes: feedPullMaxBytes,
		IdleAfter:    c.Options.IdleAfter,
		Clock:        wallClock,
	}
}

func (c *Config) cadence() processing.Cadence {
	return processing.Cadence{
		FirePeriod:         c.Options.Limits.EarlyFirePeriod,
		MaxHeldBytes:       c.Options.FeedMaxBytes - c.MaxFootprint,
		CheckpointInterval: c.Options.CheckpointInterval,
	}
}

func (c *Config) alerts() []selfalert.Rule {
	options := &c.Options
	cycle := options.Checkpoint(provisionEpoch).WorstCycle()
	stale := processing.LongestUnsecured(options.CheckpointInterval, options.Limits.EarlyFirePeriod, cycle)
	return slices.Concat(
		selfalert.GraphRules(processing.LongestWatermarkLag(&options.Limits, options.IdleAfter)),
		selfalert.FeedRules(),
		selfalert.CheckpointRules(stale),
	)
}

func stopBudgets() processing.Budgets {
	return processing.Budgets{
		StoreClose:       checkpoint.StopBudget,
		FeedWait:         feed.StopBudget,
		LeaseRelease:     lease.ReleaseBudget,
		SeveredLeaseWait: lease.SeveredWait,
	}
}
