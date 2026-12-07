package partition

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	leaseTTL         = 25 * time.Second
	leaseLostAfter   = 20 * time.Second
	leaseRenewEvery  = 2500 * time.Millisecond
	leaseRetryEvery  = time.Second
	leaseAttemptTime = time.Second

	checkpointUploadRate = 64 * size.MiB
	bucketPerImageTenths = 44
	tenths               = 10
	feedPullMaxBytes     = 16 * size.MiB
	restoreFixedBudget   = 30 * time.Second

	provisionEpoch uint64 = 0

	FieldIdleAfter     fielderr.Name = "partition.IdleAfter"
	FieldCheckpointDir fielderr.Name = "partition.CheckpointDir"
)

type Options struct {
	Partition          uint16
	Instance           string
	Streams            natsjs.Topology
	Limits             topology.Limits
	RulesHash          uint32
	FeedMaxBytes       int64
	IdleAfter          time.Duration
	CheckpointInterval time.Duration
	CheckpointDir      string
	Recovery           *processing.DiscardTarget
	RecoveryEnv        string
}

func (cfg *Options) Validate() error {
	return errors.Join(
		cfg.Limits.Validate(),
		validateIdleAfter(cfg.IdleAfter, cfg.Limits.EarlyFirePeriod),
		validateCheckpointDir(cfg.CheckpointDir),
	)
}

func validateIdleAfter(idleAfter, earlyFirePeriod time.Duration) error {
	if idleAfter >= earlyFirePeriod {
		return nil
	}
	return &fielderr.Error{
		Field: FieldIdleAfter,
		Err:   fmt.Errorf("%s %w", idleAfter, fielderr.ErrBelow),
		Bound: fielderr.Bound{
			Field: traffic.FieldEarlyFirePeriod,
			Value: earlyFirePeriod.String(),
		},
	}
}

func validateCheckpointDir(dir string) error {
	if dir == "" {
		return &fielderr.Error{
			Field: FieldCheckpointDir,
			Err:   fielderr.ErrRequired,
		}
	}
	if err := checkpoint.ProbeDir(dir); err != nil {
		return &fielderr.Error{
			Field: FieldCheckpointDir,
			Err:   err,
		}
	}
	return nil
}

func (cfg *Options) Lease(logger *slog.Logger) *lease.Options {
	return &lease.Options{
		Partition:   cfg.Partition,
		Topology:    cfg.Streams,
		Instance:    cfg.Instance,
		TTL:         leaseTTL,
		RenewEvery:  leaseRenewEvery,
		RetryEvery:  leaseRetryEvery,
		AttemptTime: leaseAttemptTime,
		LostAfter:   leaseLostAfter,
		Logger:      logger,
	}
}

func (cfg *Options) Checkpoint(epoch uint64) *checkpoint.Options {
	worst := cfg.Limits.WorstCheckpointBytes()
	return &checkpoint.Options{
		Topology:   cfg.Streams,
		Partition:  cfg.Partition,
		Epoch:      epoch,
		LeaseTTL:   leaseTTL,
		UploadRate: checkpointUploadRate,
		WorstImage: worst,
		MaxBytes:   bucketBytes(worst),
		SpoolDir:   cfg.CheckpointDir,
		LimitsHash: cfg.Limits.Hash(),
		RulesHash:  cfg.RulesHash,
	}
}

func (cfg *Options) ProvisionCheckpoint() *checkpoint.Options {
	return cfg.Checkpoint(provisionEpoch)
}

func bucketBytes(worstImage int64) int64 {
	return (worstImage*bucketPerImageTenths + tenths - 1) / tenths
}

func resumeRequest(cfg *Options, now time.Time) processing.ResumeRequest {
	return processing.ResumeRequest{
		Partition: cfg.Partition,
		Limits:    &cfg.Limits,
		StartedAt: now,
		Discard:   cfg.Recovery,
	}
}

func restoreBudget(worstImage int64) time.Duration {
	return restoreFixedBudget + processing.ResumeBudget(checkpoint.ReadTime(worstImage))
}
