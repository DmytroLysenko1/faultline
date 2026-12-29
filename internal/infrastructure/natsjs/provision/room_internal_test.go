package provision

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	twoNodes         = 2
	threeNodes       = 3
	twoPartitions    = 2
	oneCopy          = 1
	threeCopies      = 3
	unlimitedAccount = -1
	smallerStreams   = "lower STREAM_MAX_BYTES or raise WINDOW_SIZE"
	neededByOne      = rightstest.StreamBytes + natsjs.DeadLetterMaxBytes + checkpointBucketBytes
	neededByThree    = threePartitions*(rightstest.StreamBytes+checkpointBucketBytes) + natsjs.DeadLetterMaxBytes
	printedByOne     = 1129 << 20
	movedBytes       = 10 << 20
	fillerBytes      = twoPartitions * movedBytes
	fillerStream     = "FILLER"
	unevenBytes      = rightstest.StreamBytes - 1
	ownerOnly        = 0o600

	refusedByOne     = "nats: API error: code=500 err_code=10047 description=insufficient storage resources available"
	refusedByCluster = "nats: API error: code=400 err_code=10005 " +
		"description=no suitable peers for placement, insufficient storage"
	needOfOne = " — the streams need 1129MiB when one server holds them all " +
		"(DLQ 1024.0 MiB, SPANS_P0 64.0 MiB, OBJ_checkpoints_p0 40.0 MiB)" + whatToSet
	needOfTwo = " — the streams need 1233MiB when one server holds them all " +
		"(DLQ 1024.0 MiB, SPANS_P0 64.0 MiB, SPANS_P1 64.0 MiB, OBJ_checkpoints_p0 40.0 MiB, OBJ_checkpoints_p1 40.0 MiB)" +
		whatToSet
	needOfRaised = " — the streams need 1139MiB when one server holds them all " +
		"(DLQ 1024.0 MiB, SPANS_P0 74.0 MiB, OBJ_checkpoints_p0 40.0 MiB)" + whatToSet
	whatToSet = ", next to everything else reserved there: " +
		"raise max_file_store of every NATS server or " + smallerStreams + "; " +
		"NATS takes a lower limit only while max_file_store covers what is reserved, " +
		"and a storage limit of the account counts every copy"
)

func replicated(config *Config, copies int) *Config {
	config.Topology.Replicas = copies
	config.Checkpoint.Topology.Replicas = copies
	config.Lease.Topology.Replicas = copies
	return config
}

func TestAProvisionWithoutRoomPromisesNothingThatDoesNotFit(t *testing.T) {
	type args struct {
		nodes      int
		stopped    []int
		store      int64
		partitions int
		copies     int
	}
	type want struct {
		refusal string
		created []string
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "one server is one byte short for the last bucket of two",
			args: args{
				nodes:      singleNode,
				store:      neededByOne + rightstest.StreamBytes + checkpointBucketBytes - 1,
				partitions: twoPartitions,
				copies:     oneCopy,
			},
			want: want{
				refusal: "bucket OBJ_checkpoints_p1: " + refusedByOne + needOfTwo,
				created: []string{"DLQ", "KV_checkpoint_pointers", "OBJ_checkpoints_p0", "SPANS_P0", "SPANS_P1"},
			},
		},
		{
			name: "three servers take the first journal and are one byte short for the second",
			args: args{
				nodes:      threeNodes,
				store:      twoPartitions*rightstest.StreamBytes - 1,
				partitions: twoPartitions,
				copies:     threeCopies,
			},
			want: want{
				refusal: "ensure stream SPANS_P1: " + refusedByCluster + needOfTwo,
				created: []string{"SPANS_P0"},
			},
		},
		{
			name: "three servers are one byte short for the last bucket of two",
			args: args{
				nodes:      threeNodes,
				store:      neededByOne + rightstest.StreamBytes + checkpointBucketBytes - 1,
				partitions: twoPartitions,
				copies:     threeCopies,
			},
			want: want{
				refusal: "bucket OBJ_checkpoints_p1: " + refusedByCluster + needOfTwo,
				created: []string{"DLQ", "KV_checkpoint_pointers", "OBJ_checkpoints_p0", "SPANS_P0", "SPANS_P1"},
			},
		},
		{
			name: "one of three servers is stopped",
			args: args{
				nodes:      threeNodes,
				stopped:    []int{2},
				store:      twoPartitions*rightstest.StreamBytes - 1,
				partitions: twoPartitions,
				copies:     threeCopies,
			},
			want: want{
				refusal: "ensure stream SPANS_P1: " + refusedByCluster + needOfTwo,
				created: []string{"SPANS_P0"},
			},
		},
		{
			name: "two servers with one copy and no place for the dead letter stream",
			args: args{
				nodes:      twoNodes,
				store:      natsjs.DeadLetterMaxBytes - 1,
				partitions: onePartition,
				copies:     oneCopy,
			},
			want: want{
				refusal: "dead letter stream not ready: ensure stream DLQ: " + refusedByCluster + needOfOne,
				created: []string{"SPANS_P0"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := rightstest.StartNATS(t, tt.args.nodes, storing(tt.args.store))
			for _, node := range tt.args.stopped {
				cluster.Stop(node)
			}
			cluster.AwaitLeader()
			url := cluster.URLs()[0]
			logs := &logtest.Buffer{}
			config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), tt.args.partitions)

			got := provisionUntilVerified(t, replicated(config, tt.args.copies), logs)

			difftest.Assert(t, "code and refusal", provisioned{
				Code:    rolestack.ExitConfig,
				Refusal: tt.want.refusal,
			}, got)
			difftest.Assert(t, "streams", tt.want.created, natsjstest.StreamNames(t, url))
		})
	}
}

func TestTheNeedOfTheRefusalIsEnoughWhenItIsTypedIntoTheConfigOfNATS(t *testing.T) {
	logs := &logtest.Buffer{}
	needed := int64(unevenBytes + natsjs.DeadLetterMaxBytes + checkpointBucketBytes)
	tight := rightstest.StartNATS(t, singleNode, storing(needed-1)).URLs()[0]
	config := fullConfig(t, rights.ProvisionerName, tight, logtest.Logger(logs), onePartition)
	config.Topology.MaxBytesPerPartition = unevenBytes

	refused := provisionOnce(t, config)

	difftest.Assert(t, "code and refusal", provisioned{
		Code: rolestack.ExitConfig,
		Refusal: bucketRefused + refusedByOne + " — the streams need 1128MiB when one server holds them all " +
			"(DLQ 1024.0 MiB, SPANS_P0 64.0 MiB, OBJ_checkpoints_p0 40.0 MiB)" + whatToSet,
	}, refused)
	raised := rightstest.StartNATS(t, singleNode, storing(readByNATS(t, printedNeed(refused.Refusal)))).URLs()[0]
	config = fullConfig(t, rights.ProvisionerName, raised, logtest.Logger(logs), onePartition)
	config.Topology.MaxBytesPerPartition = unevenBytes

	mustProvision(t, config, logs)
	mustProvision(t, config, logs)
}

func printedNeed(refusal string) string {
	_, need, _ := strings.Cut(refusal, "the streams need ")
	printed, _, _ := strings.Cut(need, " when one server holds them all")
	return printed
}

func readByNATS(t *testing.T, maxFileStore string) int64 {
	t.Helper()
	path := filepath.Join(t.TempDir(), "nats.conf")
	config := fmt.Sprintf("jetstream {\n  max_file_store: %s\n}\n", maxFileStore)
	if err := os.WriteFile(path, []byte(config), ownerOnly); err != nil {
		t.Fatalf("write the config of NATS: %v", err)
	}
	options, err := server.ProcessConfigFile(path)
	if err != nil {
		t.Fatalf("NATS reads max_file_store %q: %v", maxFileStore, err)
	}
	return options.JetStreamMaxStore
}

func TestThreeServersWithNotAByteToSpareTakeEveryStream(t *testing.T) {
	url := rightstest.StartNATS(t, threeNodes, storing(neededByOne)).URLs()[0]
	logs := &logtest.Buffer{}
	config := replicated(fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), threeCopies)

	mustProvision(t, config, logs)
	mustProvision(t, config, logs)
}

func TestAStorageLimitOfTheAccountIsRefusedWithTheNeed(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	limitAccount(t, cluster, neededByOne-1)
	config := fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(&logtest.Buffer{}), onePartition)

	refused := provisionOnce(t, config)
	limitAccount(t, cluster, printedByOne)
	raised := provisionOnce(t, config)

	difftest.Assert(t, "one byte short and the printed need", []provisioned{
		{
			Code:    rolestack.ExitConfig,
			Refusal: bucketRefused + refusedByOne + needOfOne,
		},
		{
			Code: rolestack.ExitOK,
		},
	}, []provisioned{refused, raised})
}

func limitAccount(t *testing.T, cluster *natsjstest.Cluster, bytes int64) {
	t.Helper()
	err := cluster.Servers[0].GlobalAccount().UpdateJetStreamLimits(map[string]server.JetStreamAccountLimits{
		"": {
			MaxMemory:    unlimitedAccount,
			MaxStore:     bytes,
			MaxStreams:   unlimitedAccount,
			MaxConsumers: unlimitedAccount,
		},
	})
	if err != nil {
		t.Fatalf("limit the account: %v", err)
	}
}

func TestAStoreLoweredUnderWhatIsReservedIsRefusedAlsoWithLowerLimits(t *testing.T) {
	var options *server.Options
	cluster := rightstest.StartNATS(t, singleNode, storing(printedByOne), func(used *server.Options) {
		options = used
	})
	logs := &logtest.Buffer{}
	mustProvision(t, fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(logs), onePartition), logs)
	before := natsjstest.StreamNames(t, cluster.URLs()[0])
	cluster.Stop(0)
	options.JetStreamMaxStore = neededByOne - 1
	cluster.Restart(0)
	lowered := fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(logs), onePartition)
	lowered.Topology.MaxBytesPerPartition = rightstest.StreamBytes / 2

	got := provisionOnce(t, lowered)

	difftest.Assert(t, "code and refusal", provisioned{
		Code: rolestack.ExitConfig,
		Refusal: "ensure stream SPANS_P0: " + refusedByOne + " — the streams need 1097MiB when one server holds them all " +
			"(DLQ 1024.0 MiB, OBJ_checkpoints_p0 40.0 MiB, SPANS_P0 32.0 MiB)" + whatToSet,
	}, got)
	difftest.Assert(t, "streams", before, natsjstest.StreamNames(t, cluster.URLs()[0]))
}

func TestSpaceMovesBetweenStreamsWhenTheLowerLimitGoesFirst(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(printedByOne+movedBytes)).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
	config.Checkpoint.MaxBytes = checkpointBucketBytes + movedBytes
	mustProvision(t, config, logs)
	config.Checkpoint.MaxBytes = checkpointBucketBytes
	config.Topology.MaxBytesPerPartition = rightstest.StreamBytes + movedBytes

	together := provisionOnce(t, config)
	config.Topology.MaxBytesPerPartition = rightstest.StreamBytes
	lower := provisionOnce(t, config)
	config.Topology.MaxBytesPerPartition = rightstest.StreamBytes + movedBytes
	then := provisionOnce(t, config)

	difftest.Assert(t, "both at once, the lower limit, then the raised one", []provisioned{
		{
			Code:    rolestack.ExitConfig,
			Refusal: "ensure stream SPANS_P0: " + refusedByOne + needOfRaised,
		},
		{},
		{},
	}, []provisioned{together, lower, then})
}

type unequalServers struct {
	cluster *natsjstest.Cluster
	config  *Config
	logs    *logtest.Buffer
	stream  string
	behind  int
	raised  int64
}

func TestTheNextRunRaisesAJournalOnTheServerThatGotRoomMeanwhile(t *testing.T) {
	servers := raisedOnTwoOfThree(t, "SPANS_P0", func(config *Config) int64 {
		config.Topology.MaxBytesPerPartition = rightstest.StreamBytes + movedBytes
		return config.Topology.MaxBytesPerPartition
	})
	natsjstest.DropStream(t, servers.cluster.URLs()[0], fillerStream)

	mustProvision(t, servers.config, servers.logs)

	servers.awaitTheRaisedLimit(t)
}

func TestARestartWithRoomRaisesABucketThatTheNextRunDoesNotAskFor(t *testing.T) {
	servers := raisedOnTwoOfThree(t, objectStreamP0, func(config *Config) int64 {
		config.Checkpoint.MaxBytes = checkpointBucketBytes + movedBytes
		return config.Checkpoint.MaxBytes
	})
	natsjstest.DropStream(t, servers.cluster.URLs()[0], fillerStream)

	servers.cluster.Stop(servers.behind)
	servers.cluster.Restart(servers.behind)
	servers.cluster.AwaitLeader()

	servers.awaitTheRaisedLimit(t)
	mustProvision(t, servers.config, servers.logs)
}

func raisedOnTwoOfThree(t *testing.T, stream string, raise func(config *Config) int64) *unequalServers {
	t.Helper()
	cluster := rightstest.StartNATS(t, threeNodes, func(options *server.Options) {
		options.JetStreamMaxStore = printedByOne + fillerBytes
		options.Tags.Add(options.ServerName)
	})
	logs := &logtest.Buffer{}
	url := cluster.URLs()[0]
	config := replicated(fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), threeCopies)
	mustProvision(t, config, logs)
	info, _ := natsjstest.StreamInfo(t, url, stream)
	behind := slices.IndexFunc(cluster.Servers, func(running *server.Server) bool {
		return !running.JetStreamIsLeader() && running.Name() != info.Cluster.Leader
	})
	fill(t, url, cluster.Servers[behind].Name())
	half := slices.Repeat([]int64{info.Config.MaxBytes}, threeNodes)
	raised := raise(config)
	for node := range half {
		if node != behind {
			half[node] = raised
		}
	}

	provisionOnce(t, config)

	waittest.Eventually(t, "the old limit on the server without room only", func() bool {
		return slices.Equal(half, limitOnEachServer(t, cluster, stream))
	})
	return &unequalServers{
		cluster: cluster,
		config:  config,
		logs:    logs,
		stream:  stream,
		behind:  behind,
		raised:  raised,
	}
}

func fill(t *testing.T, url, node string) {
	t.Helper()
	_, err := natsjstest.JetStream(t, url).CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     fillerStream,
		MaxBytes: fillerBytes,
		Placement: &jetstream.Placement{
			Tags: []string{node},
		},
	})
	if err != nil {
		t.Fatalf("fill %s: %v", node, err)
	}
}

func (s *unequalServers) awaitTheRaisedLimit(t *testing.T) {
	t.Helper()
	want := slices.Repeat([]int64{s.raised}, threeNodes)
	waittest.Eventually(t, "the raised limit on every server", func() bool {
		return slices.Equal(want, limitOnEachServer(t, s.cluster, s.stream))
	})
}

func limitOnEachServer(t *testing.T, cluster *natsjstest.Cluster, stream string) []int64 {
	t.Helper()
	var limits []int64
	for _, running := range cluster.Servers {
		info, err := running.Jsz(&server.JSzOptions{
			Accounts: true,
			Streams:  true,
			Config:   true,
		})
		if err != nil {
			t.Fatalf("read the streams of %s: %v", running.Name(), err)
		}
		for _, account := range info.AccountDetails {
			for i := range account.Streams {
				if account.Streams[i].Name == stream {
					limits = append(limits, account.Streams[i].Config.MaxBytes)
				}
			}
		}
	}
	return limits
}

func TestAStreamWithoutALimitIsNotInTheNeed(t *testing.T) {
	open := []jetstream.StreamConfig{
		{
			Name: "OPEN",
		},
	}

	difftest.Assert(t, "limits", []membudget.Contribution(nil), limited(open))
}

func TestASecondProvisionThatFinishesDuringTheFirstLeavesRoomOnATightStore(t *testing.T) {
	streams := []string{
		"SPANS_P0", "SPANS_P1", "SPANS_P2", "DLQ", objectStreamP0, "OBJ_checkpoints_p1", "OBJ_checkpoints_p2",
	}
	for _, stream := range streams {
		t.Run("before the create of "+stream, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode, storing(neededByThree+freeByte)).URLs()[0]
			proxy := natsjstest.StartProxy(t, url)
			verdict, held := natsjstest.Hold()
			reached := make(chan struct{})
			reach := sync.OnceFunc(func() {
				close(reached)
			})
			creates := natsjstest.Prefixed(natsjstest.StreamCreateAPIPrefix + stream)
			proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
				if !creates(f) {
					return natsjstest.Forward()
				}
				reach()
				return verdict
			})
			logs := &logtest.Buffer{}
			first := fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), threePartitions)
			second := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), threePartitions)
			ended := make(chan provisioned, 1)
			go func() {
				ended <- provisionOnce(t, first)
			}()
			select {
			case <-reached:
			case early := <-ended:
				t.Fatalf("the first run ended before it asked for %s: %v", stream, early)
			}

			whole := provisionOnce(t, second)
			held.Release()

			difftest.Assert(t, "the second run and the first", []provisioned{{}, {}}, []provisioned{whole, <-ended})
		})
	}
}
