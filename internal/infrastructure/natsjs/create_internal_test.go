package natsjs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	limitedBytes  = 1 << 30
	callerMinutes = 2 * time.Minute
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
	tests := []struct {
		name    string
		cluster bool
		bytes   int64
		within  time.Duration
		answers []error
		want    createOutcome
	}{
		{
			name:    "a cluster has room",
			cluster: true,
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
			bytes:   limitedBytes,
			within:  callerMinutes,
			answers: []error{nil},
			want: createOutcome{
				Asked: []time.Duration{0},
			},
		},
		{
			name:    "a stream without a limit reserves nothing",
			cluster: true,
			within:  callerMinutes,
			answers: []error{nil},
			want: createOutcome{
				Asked: []time.Duration{0},
			},
		},
		{
			name:    "a report of freed space comes late",
			cluster: true,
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
			cluster: true,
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
			cluster: true,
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
			cluster: true,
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
			name:    "the caller has no time for the first report",
			cluster: true,
			bytes:   limitedBytes,
			within:  time.Second,
			want: createOutcome{
				Ended:   time.Second,
				Refusal: "context deadline exceeded",
			},
		},
		{
			name:    "the caller has no time for a second question and still hears the refusal",
			cluster: true,
			bytes:   limitedBytes,
			within:  2 * time.Second,
			answers: []error{full},
			want: createOutcome{
				Asked: []time.Duration{1500 * time.Millisecond},
				Ended: 2 * time.Second,
				Refusal: "nats: nats: API error: code=503 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage: " +
					"not asked again: context deadline exceeded",
				Full: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				js := &scriptedCreates{
					conn:    connectedTo(t, tt.cluster),
					answers: tt.answers,
				}
				ctx, cancel := context.WithTimeout(t.Context(), tt.within)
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

func connectedTo(t *testing.T, cluster bool) *nats.Conn {
	t.Helper()
	if cluster {
		return natsjstest.ConnectSilentMember(t).NATS
	}
	return natsjstest.ConnectSilent(t).NATS
}
