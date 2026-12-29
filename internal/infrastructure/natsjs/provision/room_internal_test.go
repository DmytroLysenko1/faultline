package provision

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	twoNodes         = 2
	threeNodes       = 3
	unlimitedAccount = -1
	journalSizeEnv   = "STREAM_MAX_BYTES"
	bucketSizeEnv    = "SKETCH_MAX_ENTRIES"
	freeByte         = 1
	neededBytes      = rightstest.StreamBytes + natsjs.DeadLetterMaxBytes + checkpointBucketBytes
	foreignStream    = "OTHER"
	foreignBytes     = 32 << 20
	trialCreate      = natsjstest.StreamCreateAPIPrefix + trialStream
	trialDelete      = natsjstest.StreamAPIPrefix + "DELETE." + trialStream

	neededFresh = "NATS has no room for the streams: 1128.0 MiB needed on each server " +
		"(SPANS_P0 64.0 MiB, DLQ 1024.0 MiB, OBJ_checkpoints_p0 40.0 MiB), 1128.0 MiB of it not reserved yet; " +
		"NATS has less and does not say how much: "
	refusedByOne   = "nats: API error: code=500 err_code=10047 description=insufficient storage resources available"
	refusedByThree = "nats: API error: code=400 err_code=10005 " +
		"description=no suitable peers for placement, insufficient storage"
	whatToSet = " — lower STREAM_MAX_BYTES or SKETCH_MAX_ENTRIES, or raise max_file_store of every NATS server " +
		"(or the storage limit of the account, if it has one)"

	peerOffline = `{"error":{"code":400,"err_code":10005,` +
		`"description":"no suitable peers for placement, peer offline, insufficient storage"}}`
)

var errReadBroken = errors.New("stream read broken")

func storing(bytes int64) func(*server.Options) {
	return func(options *server.Options) {
		options.JetStreamMaxStore = bytes
	}
}

func replicated(config *Config, replicas int) *Config {
	config.Topology.Replicas = replicas
	config.Checkpoint.Topology.Replicas = replicas
	config.Lease.Topology.Replicas = replicas
	return config
}

func TestProvisionWithoutRoomIsRefusedBeforeAnythingIsCreated(t *testing.T) {
	tests := []struct {
		name string
		args int
		want string
	}{
		{
			name: "one server",
			args: singleNode,
			want: neededFresh + refusedByOne + whatToSet,
		},
		{
			name: "three servers",
			args: threeNodes,
			want: neededFresh + refusedByThree + whatToSet,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, tt.args, storing(neededBytes-1)).URLs()[0]
			logs := &logtest.Buffer{}
			config := replicated(fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), tt.args)

			got := provisionOnce(t, config)

			difftest.Assert(t, "code, refusal and streams", []any{
				provisioned{
					Code:    rolestack.ExitConfig,
					Refusal: tt.want,
				},
				[]string(nil),
			}, []any{got, natsjstest.StreamNames(t, url)})
		})
	}
}

func TestProvisionWithJustEnoughRoomPassesAndASecondRunChecksNothing(t *testing.T) {
	for name, nodes := range map[string]int{
		"one server":    singleNode,
		"three servers": threeNodes,
	} {
		t.Run(name, func(t *testing.T) {
			url := rightstest.StartNATS(t, nodes, storing(neededBytes+freeByte)).URLs()[0]
			proxy := natsjstest.StartProxy(t, url)
			trials := countCreates(proxy, trialStream, forwarded)
			logs := &logtest.Buffer{}
			config := replicated(fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition), nodes)

			mustProvision(t, config, logs)
			first := trials.Load()
			mustProvision(t, config, logs)

			difftest.Assert(t, "room checks of each run, warnings and the leftover of the check", []any{
				true, first, 0, false,
			}, []any{first > 0, trials.Load(), len(logs.All(t, eventRoomUnproven)), trialIsThere(t, url)})
		})
	}
}

func trialIsThere(t *testing.T, url string) bool {
	t.Helper()
	_, found := natsjstest.StreamInfo(t, url, trialStream)
	return found
}

func TestSpaceReservedByAStreamOfAnotherProgramCounts(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+foreignBytes-1)).URLs()[0]
	createStream(t, url, foreignStream, foreignBytes)

	got := provisionOnce(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(&logtest.Buffer{}), onePartition))

	difftest.Assert(t, "code, refusal and streams", []any{
		provisioned{
			Code:    rolestack.ExitConfig,
			Refusal: neededFresh + refusedByOne + whatToSet,
		},
		[]string{foreignStream},
	}, []any{got, natsjstest.StreamNames(t, url)})
}

func createStream(t *testing.T, url, name string, bytes int64) {
	t.Helper()
	_, err := natsjstest.JetStream(t, url).CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     name,
		MaxBytes: bytes,
	})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
}

func TestTheStorageLimitOfTheAccountCounts(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	limitAccount(t, cluster, neededBytes-1)
	config := fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(&logtest.Buffer{}), onePartition)

	refused := provisionOnce(t, config)
	limitAccount(t, cluster, neededBytes+freeByte)
	raised := provisionOnce(t, config)

	difftest.Assert(t, "one byte short and exactly enough", []provisioned{
		{
			Code:    rolestack.ExitConfig,
			Refusal: neededFresh + refusedByOne + whatToSet,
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

func TestStreamsThatFitOnlySpreadOverTheServersAreNotRefused(t *testing.T) {
	url := rightstest.StartNATS(t, twoNodes, storing(neededBytes-1)).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)

	mustProvision(t, config, logs)

	assertUnproven(t, logs, refusedByThree)
	difftest.Assert(t, "the leftover of the check", false, trialIsThere(t, url))
}

func assertUnproven(t *testing.T, logs *logtest.Buffer, cause string) {
	t.Helper()
	warnings := logs.All(t, eventRoomUnproven)
	if len(warnings) != 1 {
		t.Fatalf("want one %s, got:\n%s", eventRoomUnproven, logs.String())
	}
	difftest.Assert(t, eventRoomUnproven, []any{
		slog.LevelWarn.String(),
		"1128.0 MiB needed on each server (SPANS_P0 64.0 MiB, DLQ 1024.0 MiB, OBJ_checkpoints_p0 40.0 MiB), " +
			"1128.0 MiB of it not reserved yet",
		cause,
		"check that max_file_store of every NATS server covers the need",
	}, []any{warnings[0]["level"], warnings[0]["need"], warnings[0]["error"], warnings[0]["hint"]})
}

func TestAnAnswerThatDoesNotProveMissingRoomDoesNotRefuse(t *testing.T) {
	tests := []struct {
		name string
		args func(*natsjstest.Frame) natsjstest.Verdict
		want string
	}{
		{
			name: "a server is offline",
			args: answeredOn(trialCreate, peerOffline),
			want: "nats: API error: code=400 err_code=10005 " +
				"description=no suitable peers for placement, peer offline, insufficient storage",
		},
		{
			name: "the creds may not delete the stream of the check",
			args: dropped(trialDelete),
			want: context.DeadlineExceeded.Error(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			proxy := natsjstest.StartProxy(t, url)
			proxy.Intercept(tt.args)
			logs := &logtest.Buffer{}

			mustProvision(t, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition), logs)

			warnings := logs.All(t, eventRoomUnproven)
			if len(warnings) != 1 {
				t.Fatalf("want one %s, got:\n%s", eventRoomUnproven, logs.String())
			}
			cause, _ := warnings[0]["error"].(string)
			difftest.Assert(t, "the cause and the leftover of the check", []bool{true, false}, []bool{
				strings.Contains(cause, tt.want),
				trialIsThere(t, url),
			})
		})
	}
}

func answeredOn(subject, answer string) func(*natsjstest.Frame) natsjstest.Verdict {
	return func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject != subject {
			return natsjstest.Forward()
		}
		return natsjstest.Answer([]byte(answer))
	}
}

func dropped(subject string) func(*natsjstest.Frame) natsjstest.Verdict {
	return func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject != subject {
			return natsjstest.Forward()
		}
		return natsjstest.Drop()
	}
}

func TestAProvisionAfterAKilledRoomCheckFreesItsSpace(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	createStream(t, url, trialStream, neededBytes+freeByte)
	logs := &logtest.Buffer{}

	mustProvision(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), logs)

	difftest.Assert(t, "the leftover of the check", false, trialIsThere(t, url))
}

func TestARoomCheckWhoseAnswerIsLostLeavesNothing(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(natsjstest.OnceOn(trialCreate, natsjstest.LoseReply))
	logs := &logtest.Buffer{}

	mustProvision(t, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition), logs)

	difftest.Assert(t, "warnings and the leftover of the check", []any{1, false}, []any{
		len(logs.All(t, eventRoomUnproven)),
		trialIsThere(t, url),
	})
}

func TestARoomCheckThatCannotBeFreedStopsTheProvisionAndSaysSo(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	var held atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == trialCreate {
			held.Store(true)
		}
		if f.Subject == trialDelete && held.Load() {
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	logs := &logtest.Buffer{}

	stopped := provisionOnce(t, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition))
	mustProvision(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), logs)

	difftest.Assert(t, "code, the advice of the first run and the leftover after the second", []any{
		rolestack.ExitFailure, true, false,
	}, []any{
		stopped.Code,
		strings.HasPrefix(stopped.Refusal,
			"the stream of the room check may still hold its space, run faultline provision again: "),
		trialIsThere(t, url),
	})
}

func TestAProvisionStoppedDuringTheRoomCheckLeavesNothing(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	proxy.Intercept(natsjstest.OnceOn(trialCreate, func() natsjstest.Verdict {
		stop()
		return natsjstest.LoseReply()
	}))

	code, refusal := Run(ctx, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(&logtest.Buffer{}), onePartition))

	difftest.Assert(t, "code, refusal and streams", []any{
		rolestack.ExitFailure, "check the room for the streams: context canceled", []string(nil),
	}, []any{
		code,
		difftest.ErrText(refusal),
		natsjstest.StreamNames(t, url),
	})
}

func TestStreamsThatAnotherProvisionCreatesDuringTheCheckAreNotCountedTwice(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	logs := &logtest.Buffer{}
	mustProvision(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), logs)
	proxy := natsjstest.StartProxy(t, url)
	trials := countCreates(proxy, trialStream, natsjstest.StreamMissing(objectStreamP0, 1))

	mustProvision(t, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition), logs)

	difftest.Assert(t, "a room check was tried and warnings", []any{true, 0}, []any{
		trials.Load() > 0,
		len(logs.All(t, eventRoomUnproven)),
	})
}

func TestARoomCheckOfAnotherProvisionDoesNotFailTheCreate(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(natsjstest.OnceOn(natsjstest.StreamCreateAPIPrefix+spansStreamP0, func() natsjstest.Verdict {
		createStream(t, url, trialStream, neededBytes)
		return natsjstest.Forward()
	}))
	logs := &logtest.Buffer{}

	mustProvision(t, fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition), logs)

	difftest.Assert(t, "the leftover of the check", false, trialIsThere(t, url))
}

func TestALimitLoweredUnderTheReservedSpaceIsRefusedWithTheNeed(t *testing.T) {
	var options *server.Options
	cluster := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte), func(used *server.Options) {
		options = used
	})
	logs := &logtest.Buffer{}
	mustProvision(t, fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(logs), onePartition), logs)
	before := natsjstest.StreamNames(t, cluster.URLs()[0])
	cluster.Stop(0)
	options.JetStreamMaxStore = neededBytes - 1
	cluster.Restart(0)

	got := provisionOnce(t, fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(logs), onePartition))

	lowered := fullConfig(t, rights.ProvisionerName, cluster.URLs()[0], logtest.Logger(logs), onePartition)
	lowered.Topology.MaxBytesPerPartition = rightstest.StreamBytes / 2
	difftest.Assert(t, "the refusal of a lower limit",
		"NATS has no room for the streams: 1096.0 MiB needed on each server "+
			"(SPANS_P0 32.0 MiB, DLQ 1024.0 MiB, OBJ_checkpoints_p0 40.0 MiB), 0.0 MiB of it not reserved yet; "+
			"NATS has less and does not say how much: ensure stream SPANS_P0: "+refusedByOne+whatToSet,
		provisionOnce(t, lowered).Refusal)
	difftest.Assert(t, "code, refusal and the streams kept", []any{
		provisioned{
			Code: rolestack.ExitConfig,
			Refusal: "NATS has no room for the streams: 1128.0 MiB needed on each server " +
				"(SPANS_P0 64.0 MiB, DLQ 1024.0 MiB, OBJ_checkpoints_p0 40.0 MiB), 0.0 MiB of it not reserved yet; " +
				"NATS has less and does not say how much: " +
				"ensure stream SPANS_P0: " + refusedByOne + whatToSet,
		},
		before,
	}, []any{got, natsjstest.StreamNames(t, cluster.URLs()[0])})
}

func TestAStreamThatTakesTheSpaceAnotherOneGivesBackIsNotRefused(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, storing(neededBytes+freeByte)).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
	mustProvision(t, config, logs)
	if err := natsjstest.JetStream(t, url).DeleteStream(t.Context(), objectStreamP0); err != nil {
		t.Fatalf("delete %s: %v", objectStreamP0, err)
	}
	createStream(t, url, foreignStream, checkpointBucketBytes+freeByte)
	config.Topology.MaxBytesPerPartition = rightstest.StreamBytes - checkpointBucketBytes

	mustProvision(t, config, logs)

	difftest.Assert(t, "warnings", 0, len(logs.All(t, eventRoomUnproven)))
}

type roomResult struct {
	Trials  []asked
	Ended   time.Duration
	Created int
	Refusal string
}

func provisionScripted(t *testing.T, js *scriptedStreams, within time.Duration) roomResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	topology := rightstest.Topology()
	topology.Partitions = onePartition
	topology.Replicas = threeNodes
	created := 0
	space := newRoom(js, &Config{
		Topology: topology,
		Checkpoint: &checkpoint.Options{
			MaxBytes: checkpointBucketBytes,
		},
	}, func(context.Context) error {
		created++
		return nil
	})
	refusal := space.provision(ctx)
	return roomResult{
		Trials: slices.DeleteFunc(js.asked, func(call asked) bool {
			return call.Replicas != threeNodes
		}),
		Ended:   time.Since(js.started),
		Created: created,
		Refusal: difftest.ErrText(refusal),
	}
}

func TestARefusalIsCheckedOnceMore(t *testing.T) {
	first := asked{
		Call:     "create zz-room",
		Bytes:    1182793728,
		Replicas: 3,
	}
	threeAreFull := []error{everyServerIsFull(), noFourthServer(), everyServerIsFull(), noFourthServer()}
	tests := []struct {
		name    string
		reads   []error
		creates []error
		stop    time.Duration
		want    roomResult
	}{
		{
			name:    "three servers are full after two seconds too",
			reads:   notFound(6),
			creates: threeAreFull,
			want: roomResult{
				Trials:  []asked{first, later(first, 2*time.Second)},
				Ended:   2 * time.Second,
				Refusal: neededFresh + refusedByThree,
			},
		},
		{
			name:    "the report of a server was late",
			reads:   notFound(6),
			creates: []error{everyServerIsFull(), noFourthServer(), nil},
			want: roomResult{
				Trials:  []asked{first, later(first, 2*time.Second)},
				Ended:   2 * time.Second,
				Created: 1,
			},
		},
		{
			name:    "one server has no reports to wait for",
			reads:   notFound(6),
			creates: []error{oneServerIsFull(), onlyOneServer(), oneServerIsFull(), onlyOneServer()},
			want: roomResult{
				Trials:  []asked{first, first},
				Refusal: neededFresh + refusedByOne,
			},
		},
		{
			name:    "the run is stopped during the wait",
			reads:   notFound(6),
			creates: threeAreFull,
			stop:    time.Second,
			want: roomResult{
				Trials:  []asked{first},
				Ended:   time.Second,
				Refusal: "check the room for the streams: context deadline exceeded",
			},
		},
		{
			name:    "the streams cannot be read any more",
			reads:   append(notFound(5), errReadBroken),
			creates: threeAreFull,
			want: roomResult{
				Trials:  []asked{first},
				Ended:   2 * time.Second,
				Refusal: "read stream OBJ_checkpoints_p0: stream read broken",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				js := script()
				js.reads, js.creates, js.deletes = tt.reads, tt.creates, notFound(6)

				got := provisionScripted(t, js, cmp.Or(tt.stop, time.Minute))

				difftest.Assert(t, "trials, end, creates and refusal", tt.want, got)
			})
		})
	}
}

func TestStreamsThatCannotBeReadStopTheProvisionBeforeAnyTrial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js := script()
		js.reads = []error{jetstream.ErrStreamNotFound, errReadBroken}

		got := provisionScripted(t, js, time.Minute)

		difftest.Assert(t, "trials, end, creates and refusal", roomResult{
			Refusal: "read stream DLQ: stream read broken",
		}, got)
	})
}
