package provision

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	leaseStream            = "KV_leases"
	shrunkStreamBytes      = 512 << 20
	shortStreamWindow      = time.Minute
	shortObjectWindow      = 30 * time.Second
	shortObjectBytes       = 64 << 20
	shortLeaseTTL          = 10 * time.Second
	longLeaseTTL           = time.Minute
	largerStreamBytes      = 3 << 30
	longerStreamWindow     = 10 * time.Minute
	largerWorstImage       = 2 * checkpointWorstImage
	largerBucketBytes      = 2 * checkpointBucketBytes
	provisionRounds        = 10
	provisionsPerRound     = 2
	staggeredRounds        = 12
	unverifiedRetries      = 2
	cleanOnePartitionNotes = 1
)

type drift func(t *testing.T, url string)

func cleanView() strictView {
	return strictView{
		CheckpointNotes: make([][]natsjs.Drift, cleanOnePartitionNotes),
	}
}

func TestProvisionLeavesNothingForAStrictVerify(t *testing.T) {
	type args struct {
		config func(config *Config)
		drift  drift
	}
	tests := []struct {
		name    string
		args    args
		want    strictView
		wantErr error
	}{
		{
			name: "the defaults",
			want: cleanView(),
		},
		{
			name: "a larger stream",
			args: args{
				config: func(config *Config) {
					config.Topology.MaxBytesPerPartition = largerStreamBytes
				},
			},
			want: cleanView(),
		},
		{
			name: "a longer duplicate window",
			args: args{
				config: func(config *Config) {
					config.Topology.DuplicateWindow = longerStreamWindow
				},
			},
			want: cleanView(),
		},
		{
			name: "s2 compression",
			args: args{
				config: func(config *Config) {
					config.Topology.Compression = natsjs.CompressionS2
				},
			},
			want: cleanView(),
		},
		{
			name: "a larger checkpoint image",
			args: args{
				config: func(config *Config) {
					config.Checkpoint.WorstImage = largerWorstImage
					config.Checkpoint.MaxBytes = largerBucketBytes
				},
			},
			want: cleanView(),
		},
		{
			name: "a shrunk stream with a short window",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
						c.MaxBytes = shrunkStreamBytes
						c.Duplicates = shortStreamWindow
					})
				},
			},
			want: cleanView(),
		},
		{
			name: "a removed dead-letter stream",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.DropStream(t, url, natsjs.DeadLetterStream)
				},
			},
			want: cleanView(),
		},
		{
			name: "a short checkpoint bucket",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
						c.MaxBytes = shortObjectBytes
						c.Duplicates = shortObjectWindow
					})
				},
			},
			want: cleanView(),
		},
		{
			name: "an oversized checkpoint bucket",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
						c.MaxBytes = oversizedObjectBytes
					})
				},
			},
			want: cleanView(),
		},
		{
			name: "a shorter lease TTL",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.EditStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
						c.MaxAge = shortLeaseTTL
						c.Duplicates = shortLeaseTTL
					})
				},
			},
			want: cleanView(),
		},
		{
			name: "a longer lease TTL",
			args: args{
				drift: func(t *testing.T, url string) {
					natsjstest.EditStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
						c.MaxAge = longLeaseTTL
					})
				},
			},
			want: cleanView(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			logs := &logtest.Buffer{}
			config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
			if tt.args.config != nil {
				tt.args.config(config)
			}
			if tt.args.drift != nil {
				mustProvision(t, config, logs)
				tt.args.drift(t, url)
			}

			mustProvision(t, config, logs)

			difftest.Assert(t, "strict verify after provision", tt.want, strictlyVerified(t, url, config))
		})
	}
}

func provisionUntilVerified(t *testing.T, config *Config, logs *logtest.Buffer) provisioned {
	got := provisionOnce(t, config)
	for range unverifiedRetries {
		if got.Code != rolestack.ExitFailure || !strings.Contains(logs.String(), rolestacktest.EventWriteProbeUnresolved) {
			return got
		}
		got = provisionOnce(t, config)
	}
	return got
}

func TestTwoConcurrentProvisionsConverge(t *testing.T) {
	for round := range provisionRounds {
		url := rightstest.StartNATS(t, singleNode).URLs()[0]

		config := provisionTwiceAtOnce(t, url, onePartition, 0)

		difftest.Assert(t, fmt.Sprintf("strict verify after both of round %d", round), cleanView(), strictlyVerified(t, url, config))
	}
}

func TestASecondProvisionStartedDuringTheFirstFindsRoomOnATightStore(t *testing.T) {
	for lag := range staggeredRounds {
		url := rightstest.StartNATS(t, singleNode, storing(neededByThree+freeByte)).URLs()[0]

		provisionTwiceAtOnce(t, url, threePartitions, time.Duration(lag)*time.Millisecond)
	}
}

func provisionTwiceAtOnce(t *testing.T, url string, partitions int, lag time.Duration) *Config {
	t.Helper()
	configs := make([]*Config, provisionsPerRound)
	logs := make([]*logtest.Buffer, provisionsPerRound)
	for index := range configs {
		logs[index] = &logtest.Buffer{}
		configs[index] = fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs[index]), partitions)
	}
	runs := make([]provisioned, provisionsPerRound)
	var started sync.WaitGroup
	for index := range runs {
		started.Go(func() {
			if err := retry.Sleep(t.Context(), time.Duration(index)*lag); err != nil {
				t.Errorf("wait to start: %v", err)
			}
			runs[index] = provisionUntilVerified(t, configs[index], logs[index])
		})
	}
	started.Wait()
	for index, got := range runs {
		if got.Code != rolestack.ExitOK {
			t.Fatalf("provision %d, %s after the first = %v, want %d:\n%s", index, lag, got, rolestack.ExitOK, logs[index].String())
		}
	}
	return configs[0]
}
