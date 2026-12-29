package natsjs

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	limitedBytes  = 1 << 30
	callerMinutes = 2 * time.Minute
	threeServers  = 3
)

var errNotExpected = errors.New("asked more often than expected")

type scriptedCreates struct {
	jetstream.JetStream
	conn    *nats.Conn
	started time.Time
	answers []error
	asked   []time.Duration
}

func (s *scriptedCreates) Conn() *nats.Conn {
	return s.conn
}

func (s *scriptedCreates) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	s.asked = append(s.asked, time.Since(s.started))
	if len(s.answers) == 0 {
		return nil, errNotExpected
	}
	answer := s.answers[0]
	s.answers = s.answers[1:]
	return nil, answer
}

type createOutcome struct {
	Asked   []time.Duration
	Ended   time.Duration
	Refusal string
	Full    bool
}

func TestAStreamWithALimitIsCreatedInAClusterOnlyOnFreshReports(t *testing.T) {
	full := apiError(codeNoSuitablePeers, "no suitable peers for placement, insufficient storage")
	offline := apiError(codeNoSuitablePeers, "no suitable peers for placement, peer offline, insufficient storage")
	overAccount := apiError(codeStorageResources, "insufficient storage resources available")
	noLeader := apiError(codeClusterUnavailable, "JetStream system temporarily unavailable")
	tests := []struct {
		name    string
		conn    func(t *testing.T) *nats.Conn
		bytes   int64
		within  time.Duration
		stopped bool
		answers []error
		want    createOutcome
	}{
		{
			name:    "a cluster has room",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{nil},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond},
				Ended: 1500 * time.Millisecond,
			},
		},
		{
			name:    "one server judges at once",
			conn:    connectedToOneServer,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{nil},
			want: createOutcome{
				Asked: []time.Duration{0},
			},
		},
		{
			name:    "a stream without a limit reserves nothing",
			conn:    connectedToACluster,
			within:  callerMinutes,
			answers: []error{nil},
			want: createOutcome{
				Asked: []time.Duration{0},
			},
		},
		{
			name:    "a report of freed space comes late",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{full, nil},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second},
				Ended: 3 * time.Second,
			},
		},
		{
			name:    "the servers stay full",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{full, full},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second},
				Ended: 3 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage",
				Full: true,
			},
		},
		{
			name:    "one server is full",
			conn:    connectedToOneServer,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{overAccount},
			want: createOutcome{
				Asked:   []time.Duration{0},
				Refusal: "nats: nats: API error: code=503 err_code=10047 description=insufficient storage resources available",
				Full:    true,
			},
		},
		{
			name:    "a server that never reported comes back",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{offline, nil},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 1600 * time.Millisecond},
				Ended: 1600 * time.Millisecond,
			},
		},
		{
			name:    "a cluster refuses for another reason",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{apiError(codeMessageTooLarge, "no suitable peers for placement, insufficient storage")},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond},
				Ended: 1500 * time.Millisecond,
				Refusal: "nats: nats: API error: code=503 err_code=10054 " +
					"description=no suitable peers for placement, insufficient storage",
			},
		},
		{
			name:    "the link is down and nobody knows whether it is a cluster",
			conn:    cutFromACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{full, nil},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second},
				Ended: 3 * time.Second,
			},
		},
		{
			name:    "the second question is never answered and the first refusal is still heard",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  3200 * time.Millisecond,
			answers: []error{full, context.DeadlineExceeded, context.DeadlineExceeded},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second, 3100 * time.Millisecond},
				Ended: 3200 * time.Millisecond,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"no definite second answer: context deadline exceeded",
				Full: true,
			},
		},
		{
			name:    "the second question hears only that the leader is gone and the first refusal is still heard",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  3200 * time.Millisecond,
			answers: []error{full, noLeader, noLeader},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second, 3100 * time.Millisecond},
				Ended: 3200 * time.Millisecond,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"no definite second answer: nats: API error: code=503 err_code=10008 " +
					"description=JetStream system temporarily unavailable: context deadline exceeded",
				Full: true,
			},
		},
		{
			name:    "the connection closes before the second question and the first refusal is still heard",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{full, nats.ErrConnectionClosed},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond, 3 * time.Second},
				Ended: 3 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"no definite second answer: nats: connection closed",
				Full: true,
			},
		},
		{
			name:    "the run is stopped before the first question",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  time.Second,
			stopped: true,
			want: createOutcome{
				Ended:   time.Second,
				Refusal: "context canceled",
			},
		},
		{
			name:    "the run is stopped before the second question and the refusal is still heard",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  2 * time.Second,
			stopped: true,
			answers: []error{full},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond},
				Ended: 2 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"no definite second answer: context canceled",
				Full: true,
			},
		},
		{
			name:    "the second answer has another reason",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{full, apiError(codeMessageTooLarge, "changed")},
			want: createOutcome{
				Asked:   []time.Duration{1500 * time.Millisecond, 3 * time.Second},
				Ended:   3 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10054 description=changed",
			},
		},
		{
			name:   "the caller has no time for the first report",
			conn:   connectedToACluster,
			bytes:  limitedBytes,
			within: time.Second,
			want: createOutcome{
				Ended:   time.Second,
				Refusal: "context deadline exceeded",
			},
		},
		{
			name:    "the caller has no time for a second question and still hears the refusal",
			conn:    connectedToACluster,
			bytes:   limitedBytes,
			within:  2 * time.Second,
			answers: []error{full},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond},
				Ended: 2 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"no definite second answer: context deadline exceeded",
				Full: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				js := &scriptedCreates{
					conn:    tt.conn(t),
					answers: tt.answers,
				}
				ctx, cancel := endingAfter(t, tt.within, tt.stopped)
				defer cancel()
				js.started = time.Now()

				err := CreateStream(ctx, js, &jetstream.StreamConfig{
					MaxBytes: tt.bytes,
				})

				difftest.Assert(t, "questions, end and refusal", tt.want, createOutcome{
					Asked:   js.asked,
					Ended:   time.Since(js.started),
					Refusal: difftest.ErrText(err),
					Full:    Full(err),
				})
			})
		})
	}
}

func endingAfter(t *testing.T, within time.Duration, stopped bool) (context.Context, context.CancelFunc) {
	t.Helper()
	timed, end := context.WithTimeout(t.Context(), within)
	if !stopped {
		return timed, end
	}
	ctx, stop := context.WithCancel(t.Context())
	context.AfterFunc(timed, stop)
	return ctx, end
}

func connectedToACluster(t *testing.T) *nats.Conn {
	t.Helper()
	return natsjstest.ConnectSilentMember(t).NATS
}

func connectedToOneServer(t *testing.T) *nats.Conn {
	t.Helper()
	return natsjstest.ConnectSilent(t).NATS
}

func cutFromACluster(t *testing.T) *nats.Conn {
	t.Helper()
	member := natsjstest.ConnectSilentMember(t)
	member.Leave(t)
	synctest.Wait()
	return member.NATS
}

type scriptedLink struct {
	before  bool
	after   bool
	cluster string
	named   bool
}

func (s *scriptedLink) IsConnected() bool {
	if s.named {
		return s.after
	}
	return s.before
}

func (s *scriptedLink) ConnectedClusterName() string {
	s.named = true
	return s.cluster
}

func TestOnlyALinkThatHeldWhileTheClusterWasReadIsOneServer(t *testing.T) {
	tests := []struct {
		name string
		args *scriptedLink
		want bool
	}{
		{
			name: "connected all the time and no cluster is named",
			args: &scriptedLink{
				before: true,
				after:  true,
			},
			want: true,
		},
		{
			name: "connected to a cluster",
			args: &scriptedLink{
				before:  true,
				after:   true,
				cluster: "silent",
			},
		},
		{
			name: "it came back after the name was read",
			args: &scriptedLink{
				after: true,
			},
		},
		{
			name: "it was cut before the name was read",
			args: &scriptedLink{
				before: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "one server", tt.want, oneServer(tt.args))
		})
	}
}

func TestOnlyARefusalForSpaceMeansFull(t *testing.T) {
	const prefix = "no suitable peers for placement, "
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "every server is full",
			args: "insufficient storage",
			want: true,
		},
		{
			name: "one is full and the zone of another is taken",
			args: "insufficient storage, server tag not unique",
			want: true,
		},
		{
			name: "one is full and another is left out by a tag",
			args: "exclude tag set, insufficient storage",
			want: true,
		},
		{
			name: "one is full and another has not reported yet",
			args: "peer offline, insufficient storage",
		},
		{
			name: "one is full and another is not known yet",
			args: "insufficient storage, miscellaneous issue",
		},
		{
			name: "only the zones are taken",
			args: "server tag not unique",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "full", tt.want, Full(apiError(codeNoSuitablePeers, prefix+tt.args)))
		})
	}
}

func TestNATSStillNamesTheReasonsThatAreNotForSpace(t *testing.T) {
	cluster := natsjstest.Start(t, threeServers, func(options *server.Options) {
		options.JetStreamLimits.MaxHAAssets = 1
	})
	leader := slices.IndexFunc(cluster.Servers, (*server.Server).JetStreamIsLeader)
	url := cluster.Servers[leader].ClientURL()
	js := natsjstest.JetStream(t, url)
	if refusal := threeCopies(t, js, "FIRST"); refusal != nil {
		t.Fatalf("create the first stream: %v", refusal)
	}

	atItsLimit := threeCopies(t, js, "SECOND")
	natsjstest.DropStream(t, url, "FIRST")
	for node := range cluster.Servers {
		if node != leader {
			cluster.Stop(node)
		}
	}
	withoutTheOthers := threeCopies(t, js, "SECOND")
	t.Logf("NATS says %v; %v", atItsLimit, withoutTheOthers)

	difftest.Assert(t, "full when another server has no room", []bool{false, false}, []bool{
		placementFull(difftest.ErrText(atItsLimit) + ", insufficient storage"),
		placementFull(difftest.ErrText(withoutTheOthers) + ", insufficient storage"),
	})
}

func threeCopies(t *testing.T, js jetstream.JetStream, name string) error {
	t.Helper()
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     name,
		Replicas: threeServers,
	})
	return err
}
