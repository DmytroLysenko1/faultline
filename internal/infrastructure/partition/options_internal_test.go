package partition

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	testRecoveryEnv     = "RECOVERY_VARIABLE"
	testInstance        = "processor-test-1"
	testFeedBytes       = 64 << 20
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
	testWorstImage      = 1_355_336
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
		SettingEnv: map[fielderr.Name]string{
			traffic.FieldMaxNodes: "NODES_VARIABLE",
			stream.FieldSize:      "WINDOW_VARIABLE",
		},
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
			_, _, err := ObservedLayer(config, nil, nil, nil)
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

func TestABrokenEarlyFirePeriodHidesTheIdleRuleItBounds(t *testing.T) {
	type args struct {
		earlyFirePeriod time.Duration
		idleAfter       time.Duration
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "an early fire period above the window hides the idle rule it bounds",
			args: args{
				earlyFirePeriod: 15 * time.Second,
				idleAfter:       time.Second,
			},
			want: []string{"traffic.EarlyFirePeriod: 15s must not be above stream.Size (10s)"},
		},
		{
			name: "an idle pulse sooner than a valid early fire period names the period",
			args: args{
				earlyFirePeriod: 2 * time.Second,
				idleAfter:       time.Second,
			},
			want: []string{"partition.IdleAfter: 1s must not be below traffic.EarlyFirePeriod (2s)"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := testOptions(t)
			options.Limits.EarlyFirePeriod = tt.args.earlyFirePeriod
			options.IdleAfter = tt.args.idleAfter
			if diff := cmp.Diff(tt.want, fielderrtest.Render(options.Validate())); diff != "" {
				t.Errorf("Validate (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBrokenWindowRulesAreReportedTogetherUnderTheirOwnFields(t *testing.T) {
	options := testOptions(t)
	options.Limits.Windows = stream.Config{
		Size:            7 * time.Second,
		Delay:           -time.Second,
		AllowedLateness: -time.Second,
	}
	options.IdleAfter = options.Limits.EarlyFirePeriod

	err := options.Validate()

	if !errors.Is(err, stream.ErrInvalidConfig) {
		t.Errorf("Validate = %v, want %v", err, stream.ErrInvalidConfig)
	}
	want := []string{
		"stream.Size: 7s must divide 1h0m0s without a remainder",
		"stream.Delay: -1s must not be below 0s",
		"stream.AllowedLateness: -1s must not be below 0s",
		"stream.SlackWindows: 0 must not be below 1",
	}
	if diff := cmp.Diff(want, fielderrtest.Render(err)); diff != "" {
		t.Errorf("Validate (-want +got):\n%s", diff)
	}
}

func TestAnIdleAdvanceOutsideItsRangeIsRefused(t *testing.T) {
	tests := []struct {
		name    string
		args    time.Duration
		want    []string
		wantErr error
	}{
		{
			name:    "just below 100ms",
			args:    100*time.Millisecond - time.Nanosecond,
			want:    []string{"partition.IdleAfter: 99.999999ms must not be below 100ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "100ms",
			args: 100 * time.Millisecond,
		},
		{
			name: "five minutes",
			args: 5 * time.Minute,
		},
		{
			name:    "just above five minutes",
			args:    5*time.Minute + time.Nanosecond,
			want:    []string{"partition.IdleAfter: 5m0.000000001s must not be above 5m0s"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name:    "a negative idle advance",
			args:    -10 * time.Second,
			want:    []string{"partition.IdleAfter: -10s must not be below 100ms"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name:    "below the range and below the early fire reports the range alone",
			args:    50 * time.Millisecond,
			want:    []string{"partition.IdleAfter: 50ms must not be below 100ms"},
			wantErr: fielderr.ErrBelow,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateIdleAfter(tt.args, 100*time.Millisecond)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("validateIdleAfter = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheFeedAndCheckpointCadenceAreRefusedOutsideTheirRanges(t *testing.T) {
	type args struct {
		feedMaxBytes       int64
		checkpointInterval time.Duration
	}
	tests := []struct {
		name    string
		args    args
		want    []string
		wantErr error
	}{
		{
			name: "the lowest of both",
			args: args{
				feedMaxBytes:       48 << 20,
				checkpointInterval: time.Second,
			},
		},
		{
			name: "the highest of both",
			args: args{
				feedMaxBytes:       512 << 20,
				checkpointInterval: time.Minute,
			},
		},
		{
			name: "a feed one byte short of 48MiB",
			args: args{
				feedMaxBytes:       48<<20 - 1,
				checkpointInterval: time.Second,
			},
			want:    []string{"partition.FeedMaxBytes: 50331647B must not be below 48MiB"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a feed of 32MiB",
			args: args{
				feedMaxBytes:       32 << 20,
				checkpointInterval: time.Second,
			},
			want:    []string{"partition.FeedMaxBytes: 32MiB must not be below 48MiB"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a feed one byte above 512MiB",
			args: args{
				feedMaxBytes:       512<<20 + 1,
				checkpointInterval: time.Second,
			},
			want:    []string{"partition.FeedMaxBytes: 536870913B must not be above 512MiB"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a negative checkpoint interval",
			args: args{
				feedMaxBytes:       64 << 20,
				checkpointInterval: -10 * time.Second,
			},
			want:    []string{"partition.CheckpointInterval: -10s must not be below 1s"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a checkpoint interval just below a second",
			args: args{
				feedMaxBytes:       64 << 20,
				checkpointInterval: time.Second - time.Nanosecond,
			},
			want:    []string{"partition.CheckpointInterval: 999.999999ms must not be below 1s"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a checkpoint interval just above a minute",
			args: args{
				feedMaxBytes:       64 << 20,
				checkpointInterval: time.Minute + time.Nanosecond,
			},
			want:    []string{"partition.CheckpointInterval: 1m0.000000001s must not be above 1m0s"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "both out of range report both",
			args: args{
				feedMaxBytes:       1 << 30,
				checkpointInterval: 2 * time.Minute,
			},
			want: []string{
				"partition.FeedMaxBytes: 1GiB must not be above 512MiB",
				"partition.CheckpointInterval: 2m0s must not be above 1m0s",
			},
			wantErr: fielderr.ErrAbove,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := Options{
				FeedMaxBytes:       tt.args.feedMaxBytes,
				CheckpointInterval: tt.args.checkpointInterval,
			}
			err := options.validateFeedAndCheckpoint()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("validateFeedAndCheckpoint = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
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
		MaxBytes:   5_963_479,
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
	config.Options.FeedMaxBytes = MinFeedMaxBytes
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

func TestTheStreamsGetSmallerByLowerLimitsAndALongerWindow(t *testing.T) {
	want := []membudget.Remedy{
		membudget.Lower(natsjs.FieldStreamSize),
		membudget.Lower(traffic.FieldMaxNodes, traffic.FieldMaxEdges, matcher.FieldMaxPending,
			tombstone.FieldMaxTombstones, traffic.FieldMaxSeries, sketch.FieldMaxEntries,
			stream.FieldDelay, stream.FieldAllowedLateness, stream.FieldSlackWindows),
		membudget.Raise(stream.FieldSize),
	}

	difftest.Assert(t, "remedies", want, SmallerStreams())
}

func TestThePartitionBudgetsItsMemoryPerPart(t *testing.T) {
	smallerGraph := []membudget.Remedy{
		membudget.Lower(traffic.FieldMaxNodes, traffic.FieldMaxEdges),
	}
	want := []membudget.Contribution{
		{
			Name:  "feed credit and pull",
			Bytes: 92_274_688,
			Remedies: []membudget.Remedy{
				membudget.LowerTo(FieldFeedMaxBytes, membudget.Share{
					Bytes: 64 * size.MiB,
					Least: 48 * size.MiB,
				}),
			},
		},
		{
			Name:  "pairing, graph and traffic",
			Bytes: 2_138_280,
			Remedies: []membudget.Remedy{
				membudget.Lower(traffic.FieldMaxNodes, traffic.FieldMaxEdges, matcher.FieldMaxPending,
					tombstone.FieldMaxTombstones, traffic.FieldMaxSeries, sketch.FieldMaxEntries,
					stream.FieldDelay, stream.FieldAllowedLateness, stream.FieldSlackWindows),
				membudget.Raise(stream.FieldSize),
			},
		},
		{
			Name:     "snapshots",
			Bytes:    220_672,
			Remedies: smallerGraph,
		},
		{
			Name:  "batch apply",
			Bytes: 19_600,
		},
		{
			Name:     "checkpoint",
			Bytes:    3_229_257,
			Remedies: smallerGraph,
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
