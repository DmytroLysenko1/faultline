package partition

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	testRecoveryEnv     = "CHECKPOINT_RECOVERY"
	testInstance        = "processor-test/1"
	testFeedBytes       = 64 << 20
	minFeedBytes        = 48 << 20
	testFootprint       = 38_008_532
	testSpansPerRequest = 100
	testRulesHash       = 7
	testEpoch           = 9
	testIdleAfter       = 200 * time.Millisecond
	testCheckpointEvery = time.Second
	quarterSecond       = 250 * time.Millisecond
	smallImage          = 1 << 20
	exactImage          = 16 << 20
	worstDefaultImage   = 256 << 20
	testWorstImage      = 1_353_032
	tenBytes            = 10
	oneByte             = 1
)

var startedAt = time.Date(2026, time.December, 4, 0, 0, 0, 0, time.UTC)

func testOptions(t *testing.T) Options {
	return Options{
		Instance:           testInstance,
		Streams:            rightstest.Topology(),
		Limits:             topologytest.Limits(),
		RulesHash:          testRulesHash,
		FeedMaxBytes:       testFeedBytes,
		IdleAfter:          testIdleAfter,
		CheckpointInterval: testCheckpointEvery,
		CheckpointDir:      t.TempDir(),
		RecoveryEnv:        testRecoveryEnv,
	}
}

func testConfig(t *testing.T) *Config {
	return &Config{
		Options:            testOptions(t),
		MaxFootprint:       testFootprint,
		MaxSpansPerRequest: testSpansPerRequest,
		Clock:              clock.System{},
	}
}

func TestAnIdleAdvanceShorterThanTheEarlyFireIsRefused(t *testing.T) {
	type args struct {
		idleAfter time.Duration
	}
	tests := []struct {
		name    string
		args    args
		want    *fielderr.Error
		wantErr error
	}{
		{
			name: "shorter than the early fire",
			args: args{
				idleAfter: time.Second - time.Nanosecond,
			},
			want: &fielderr.Error{
				Field: FieldIdleAfter,
				Bound: fielderr.Bound{
					Field: traffic.FieldEarlyFirePeriod,
					Value: "1s",
				},
			},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "equal to the early fire",
			args: args{
				idleAfter: time.Second,
			},
		},
		{
			name: "longer than the early fire",
			args: args{
				idleAfter: time.Minute,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := testConfig(t)
			config.Options.IdleAfter = tt.args.idleAfter
			_, err := ObservedLayer(config, nil, nil, nil)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ObservedLayer = %v, want %v", err, tt.wantErr)
			}
			got, _ := errors.AsType[*fielderr.Error](err)
			if diff := cmp.Diff(tt.want, got, cmpopts.IgnoreFields(fielderr.Error{}, "Err")); diff != "" {
				t.Errorf("field error (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheRestoreBudgetCoversThreeReadsOfTheWorstImage(t *testing.T) {
	type args struct {
		image int64
	}
	tests := []struct {
		name    string
		args    args
		want    time.Duration
		wantErr error
	}{
		{
			name: "the worst image at the default limits",
			args: args{
				image: worstDefaultImage,
			},
			want: 80 * time.Second,
		},
		{
			name: "the worst image at the test limits",
			args: args{
				image: testWorstImage,
			},
			want: 35 * time.Second,
		},
		{
			name: "a 1 MiB image",
			args: args{
				image: smallImage,
			},
			want: 35 * time.Second,
		},
		{
			name: "an image of exactly one second of reading",
			args: args{
				image: exactImage,
			},
			want: 35 * time.Second,
		},
		{
			name: "one byte past a second",
			args: args{
				image: exactImage + 1,
			},
			want: 38 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "budget", tt.want, restoreBudget(tt.args.image))
		})
	}
}

func TestAPartitionTakesItsRestoreBudgetFromItsLimits(t *testing.T) {
	difftest.Assert(t, "budget", 35*time.Second, newUnit(testConfig(t), nil, nil, nil).restoreBudget)
}

func TestTheCheckpointBucketHoldsFourAndAHalfImages(t *testing.T) {
	type args struct {
		image int64
	}
	tests := []struct {
		name    string
		args    args
		want    int64
		wantErr error
	}{
		{
			name: "ten bytes",
			args: args{
				image: tenBytes,
			},
			want: 44,
		},
		{
			name: "one byte rounds up",
			args: args{
				image: oneByte,
			},
			want: 5,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "bucket", tt.want, bucketBytes(tt.args.image))
		})
	}
}

func TestTheStoreFeedAndLeaseFollowTheOptions(t *testing.T) {
	config := testConfig(t)
	options := &config.Options
	stored := options.Checkpoint(testEpoch)
	if err := stored.Validate(); err != nil {
		t.Errorf("checkpoint options: %v", err)
	}
	limits := topologytest.Limits()
	want := &checkpoint.Options{
		Topology:   rightstest.Topology(),
		Epoch:      testEpoch,
		LeaseTTL:   25 * time.Second,
		UploadRate: 64 << 20,
		WorstImage: testWorstImage,
		MaxBytes:   5_953_341,
		SpoolDir:   options.CheckpointDir,
		LimitsHash: limits.Hash(),
		RulesHash:  testRulesHash,
	}
	difftest.Assert(t, "checkpoint", want, stored)
	difftest.Assert(t, "feed", &feed.Options{
		Topology:     rightstest.Topology(),
		Epoch:        testEpoch,
		MaxBytes:     testFeedBytes,
		MaxFootprint: testFootprint,
		PullMaxBytes: 16 << 20,
		IdleAfter:    testIdleAfter,
		Clock:        clock.System{},
	}, config.feed(testEpoch, clock.System{}))
	leased := options.Lease(nil)
	if diff := cmp.Diff(&lease.Options{
		Topology:    rightstest.Topology(),
		Instance:    testInstance,
		TTL:         25 * time.Second,
		RenewEvery:  2500 * time.Millisecond,
		RetryEvery:  time.Second,
		AttemptTime: time.Second,
		LostAfter:   20 * time.Second,
	}, leased, cmpopts.IgnoreUnexported(lease.Options{})); diff != "" {
		t.Errorf("lease (-want +got):\n%s", diff)
	}
}

func TestTheCadenceHoldsWhatTheFeedCanCreditBeyondOneBatch(t *testing.T) {
	config := testConfig(t)
	config.Options.FeedMaxBytes = minFeedBytes
	config.Options.Limits.EarlyFirePeriod = quarterSecond
	cadence := config.cadence()
	if err := cadence.Validate(); err != nil {
		t.Errorf("cadence at the smallest feed: %v", err)
	}
	difftest.Assert(t, "cadence", processing.Cadence{
		FirePeriod:         quarterSecond,
		MaxHeldBytes:       12_323_116,
		CheckpointInterval: testCheckpointEvery,
	}, cadence)
}

func TestTheResumeRequestCarriesTheRecoveryTarget(t *testing.T) {
	options := testOptions(t)
	options.Partition = laterPartition
	options.Recovery = &processing.DiscardTarget{
		Partition:  laterPartition,
		Checkpoint: testCheckpointName,
	}
	limits := topologytest.Limits()
	difftest.Assert(t, "request", processing.ResumeRequest{
		Partition: laterPartition,
		Limits:    &limits,
		StartedAt: startedAt,
		Discard: &processing.DiscardTarget{
			Partition:  laterPartition,
			Checkpoint: testCheckpointName,
		},
	}, resumeRequest(&options, startedAt))
}

func TestThePartitionBudgetsItsMemoryPerPart(t *testing.T) {
	want := []membudget.Contribution{
		{
			Name:  "feed credit and pull",
			Bytes: 92_274_688,
		},
		{
			Name:  "pairing, graph and traffic",
			Bytes: 2_093_512,
		},
		{
			Name:  "snapshots",
			Bytes: 215_872,
		},
		{
			Name:  "batch apply",
			Bytes: 19_600,
		},
		{
			Name:  "checkpoint",
			Bytes: 3_218_473,
		},
	}
	difftest.Assert(t, "contributions", want, testConfig(t).Contributions())
}

func TestTheStopBudgetsComeFromTheStoreFeedAndLease(t *testing.T) {
	difftest.Assert(t, "budgets", processing.Budgets{
		StoreClose:       6 * time.Second,
		FeedWait:         500 * time.Millisecond,
		LeaseRelease:     600 * time.Millisecond,
		SeveredLeaseWait: 100 * time.Millisecond,
	}, stopBudgets())
}
