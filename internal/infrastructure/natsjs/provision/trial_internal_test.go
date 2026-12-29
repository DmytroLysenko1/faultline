package provision

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	threeCopies                      = 3
	missingBytes                     = 5 << 30
	badRequest                       = 400
	serverError                      = 500
	otherCode    jetstream.ErrorCode = 10052
)

type asked struct {
	At       time.Duration
	Call     string
	Bytes    int64
	Replicas int
}

type scriptedStreams struct {
	jetstream.JetStream
	started time.Time
	reads   []error
	creates []error
	deletes []error
	asked   []asked
}

func script() *scriptedStreams {
	return &scriptedStreams{
		started: time.Now(),
	}
}

func next(ctx context.Context, answers *[]error) error {
	if len(*answers) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	answer := (*answers)[0]
	*answers = (*answers)[1:]
	return answer
}

func (s *scriptedStreams) Stream(ctx context.Context, _ string) (jetstream.Stream, error) {
	return nil, next(ctx, &s.reads)
}

func (s *scriptedStreams) CreateStream(ctx context.Context, config jetstream.StreamConfig) (jetstream.Stream, error) {
	s.asked = append(s.asked, asked{
		At:       time.Since(s.started),
		Call:     "create " + config.Name,
		Bytes:    config.MaxBytes,
		Replicas: config.Replicas,
	})
	return nil, next(ctx, &s.creates)
}

func (s *scriptedStreams) DeleteStream(ctx context.Context, name string) error {
	s.asked = append(s.asked, asked{
		At:   time.Since(s.started),
		Call: "delete " + name,
	})
	return next(ctx, &s.deletes)
}

func refused(code jetstream.ErrorCode, description string) error {
	return &jetstream.APIError{
		Code:        badRequest,
		ErrorCode:   code,
		Description: description,
	}
}

func everyServerIsFull() error {
	return refused(natsjs.CodeNoSuitablePeers, "no suitable peers for placement, insufficient storage")
}

func noFourthServer() error {
	return refused(natsjs.CodeNoSuitablePeers, "no suitable peers for placement")
}

func oneServerIsFull() error {
	return &jetstream.APIError{
		Code:        serverError,
		ErrorCode:   natsjs.CodeStorageResources,
		Description: "insufficient storage resources available",
	}
}

func onlyOneServer() error {
	return refused(codeSingleServer, "replicas > 1 not supported in non-clustered mode")
}

func notFound(times int) []error {
	answers := make([]error, 0, times)
	for range times {
		answers = append(answers, jetstream.ErrStreamNotFound)
	}
	return answers
}

type trialResult struct {
	Asked    []asked
	Ended    time.Duration
	Unproven bool
	Cause    string
}

func TestARoomTrialEndsAndSaysWhatItProved(t *testing.T) {
	checkDeleted := asked{
		Call: "delete zz-room",
	}
	checkCreated := asked{
		Call:     "create zz-room",
		Bytes:    5368709120,
		Replicas: 3,
	}
	spareCreated := asked{
		Call:     "create zz-room",
		Replicas: 4,
	}
	tests := []struct {
		name string
		args scriptedStreams
		want trialResult
	}{
		{
			name: "no answer to the first delete",
			want: trialResult{
				Asked:    []asked{checkDeleted, later(checkDeleted, 2100*time.Millisecond)},
				Ended:    3 * time.Second,
				Unproven: true,
				Cause:    "context deadline exceeded",
			},
		},
		{
			name: "no answer to the create",
			args: scriptedStreams{
				deletes: notFound(2),
			},
			want: trialResult{
				Asked:    []asked{checkDeleted, checkCreated, later(checkDeleted, 2*time.Second)},
				Ended:    2 * time.Second,
				Unproven: true,
				Cause:    "context deadline exceeded",
			},
		},
		{
			name: "no answer to the delete of the second create",
			args: scriptedStreams{
				deletes: notFound(2),
				creates: []error{everyServerIsFull(), nil},
			},
			want: trialResult{
				Asked: []asked{
					checkDeleted, checkCreated, checkDeleted, spareCreated, checkDeleted,
					later(checkDeleted, 2100*time.Millisecond),
				},
				Ended: 3 * time.Second,
				Cause: "the stream of the room check may still hold its space, run faultline provision again: " +
					"context deadline exceeded",
			},
		},
		{
			name: "every server is full and there is no server without a copy",
			args: scriptedStreams{
				deletes: notFound(3),
				creates: []error{everyServerIsFull(), noFourthServer()},
			},
			want: trialResult{
				Asked: []asked{checkDeleted, checkCreated, checkDeleted, spareCreated, checkDeleted},
				Cause: "nats: API error: code=400 err_code=10005 " +
					"description=no suitable peers for placement, insufficient storage",
			},
		},
		{
			name: "the same words with another code",
			args: scriptedStreams{
				deletes: notFound(2),
				creates: []error{refused(otherCode, "no suitable peers for placement, insufficient storage")},
			},
			want: trialResult{
				Asked:    []asked{checkDeleted, checkCreated, checkDeleted},
				Unproven: true,
				Cause: "nats: API error: code=400 err_code=10052 " +
					"description=no suitable peers for placement, insufficient storage",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				js := script()
				js.creates, js.deletes = tt.args.creates, tt.args.deletes
				trial := roomTrial{
					js:       js,
					replicas: threeCopies,
				}

				got := trial.run(t.Context(), missingBytes)

				difftest.Assert(t, "calls, end and answer", tt.want, trialResult{
					Asked:    js.asked,
					Ended:    time.Since(js.started),
					Unproven: got.Unproven,
					Cause:    difftest.ErrText(got.Cause),
				})
			})
		})
	}
}

func later(call asked, at time.Duration) asked {
	call.At = at
	return call
}
