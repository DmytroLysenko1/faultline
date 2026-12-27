package feed

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
)

const (
	headersOnlyBudget = 4 * natsjs.HeaderBudget
	createdConsumer   = "io.nats.jetstream.api.v1.consumer_create_response"
	noMoreReaders     = `{"error":{"code":400,"err_code":10026,"description":"maximum consumers limit reached"}}`
	leaderAway        = `{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`
)

func letterOf(partition uint16, sequence uint64, data []byte) *deadLetter {
	return &deadLetter{
		partition: partition,
		sequence:  sequence,
		created:   streamCreated(),
		reason:    "crc",
		data:      data,
		window: window{
			high: sequence,
		},
	}
}

func foundAt(sequence uint64) lastLetter {
	return lastLetter{
		created: time.Unix(0, streamCreated().UnixNano()),
		window: window{
			high: sequence,
		},
	}
}

func publishLetters(t *testing.T, queue deadLetterQueue, letters ...*deadLetter) {
	t.Helper()
	for _, letter := range letters {
		if err := queue.Publish(t.Context(), letter); err != nil {
			t.Fatalf("Publish %d: %v", letter.sequence, err)
		}
	}
}

func wantLast(t *testing.T, queue deadLetterQueue, partition uint16, want lastLetter) {
	t.Helper()
	got, err := queue.Last(t.Context(), partition)
	if err != nil {
		t.Fatalf("Last of partition %d: %v", partition, err)
	}
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(lastLetter{}, window{})); diff != "" {
		t.Errorf("last letter of partition %d mismatch (-want +got):\n%s", partition, diff)
	}
}

func canceledByAFetch(t *testing.T, proxy *natsjstest.Proxy) context.Context {
	t.Helper()
	attempt, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, natsjstest.ConsumerNextAPIPrefix) {
			cancel()
		}
		return natsjstest.Forward()
	})
	return attempt
}

func TestTheSeedReadsTheLargestLetterWithoutItsBody(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 7, make([]byte, record.MaxRecordBytes)))
	var received atomic.Int64
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		received.Add(int64(len(f.Payload)))
		return false
	})

	wantLast(t, queue, 0, foundAt(7))

	if got := received.Load(); got > headersOnlyBudget {
		t.Errorf("the seed took %d bytes off the wire for a letter of %d, want at most %d", got, record.MaxRecordBytes,
			headersOnlyBudget)
	}
}

func TestEachPartitionFindsOnlyItsOwnLetter(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(1, 4, []byte(garbage)), letterOf(0, 2, []byte(garbage)), letterOf(10, 9, []byte(garbage)))

	wantLast(t, queue, 0, foundAt(2))
	wantLast(t, queue, 1, foundAt(4))
	wantLast(t, queue, 10, foundAt(9))
	if _, err := queue.Last(canceledByAFetch(t, proxy), 2); !errors.Is(err, errNoLetter) {
		t.Errorf("Last of a partition without letters = %v, want errNoLetter", err)
	}
}

func TestALetterWithDamagedHeadersIsMalformedNotMissing(t *testing.T) {
	tests := []struct {
		name    string
		args    nats.Header
		wantErr error
	}{
		{
			name:    "no headers",
			wantErr: errMalformedLetter,
		},
		{
			name: "a word for a window",
			args: nats.Header{
				headerCreated: []string{"1000"},
				headerWindow:  []string{garbage},
			},
			wantErr: errMalformedLetter,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			js, options := onNATS(t)
			queue := letterQueue(js, options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
			damaged := &nats.Msg{
				Subject: options.Topology.DeadLetterSubject(0),
				Header:  tt.args,
				Data:    []byte(garbage),
			}
			if _, err := js.PublishMsg(t.Context(), damaged); err != nil {
				t.Fatalf("publish the damaged letter: %v", err)
			}

			_, err := queue.Last(t.Context(), 0)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Last = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestALetterTheReaderDidNotSeeIsNeverMissed(t *testing.T) {
	tests := []struct {
		name string
		args []*deadLetter
	}{
		{
			name: "the reader saw an empty DLQ",
		},
		{
			name: "the reader saw an older letter",
			args: []*deadLetter{letterOf(0, 2, []byte(garbage))},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster, options := ensured(t)
			proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
			queue := letterQueue(natsjstest.JetStream(t, proxy.URL()), options)
			writer := letterQueue(natsjstest.JetStream(t, cluster.URLs()[0]), options)
			publishLetters(t, writer, tt.args...)
			proxy.Intercept(natsjstest.OnceOn(natsjstest.StreamMsgGetAPIPrefix, func() natsjstest.Verdict {
				if err := writer.Publish(t.Context(), letterOf(0, 5, []byte(garbage))); err != nil {
					t.Errorf("publish the newer letter: %v", err)
				}
				return natsjstest.Forward()
			}))

			_, err := queue.Last(t.Context(), 0)

			if !errors.Is(err, errNewerLetter) {
				t.Fatalf("Last = %v, want errNewerLetter", err)
			}
			wantLast(t, queue, 0, foundAt(5))
		})
	}
}

func TestAnAttemptAfterALostAnswerFindsTheLetter(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	attempt, cancel := context.WithCancel(t.Context())
	defer cancel()
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		if !strings.Contains(string(f.Payload), createdConsumer) {
			return false
		}
		cancel()
		return true
	})

	_, err := queue.Last(attempt, 0)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Last with its answer lost = %v, want context.Canceled", err)
	}
	proxy.Withhold(nil)
	wantLast(t, queue, 0, foundAt(2))
	wantLast(t, queue, 0, foundAt(2))
}

type failedStep struct {
	prefix string
	fail   func(t *testing.T, js jetstream.JetStream) natsjstest.Verdict
}

func answered(payload string) func(*testing.T, jetstream.JetStream) natsjstest.Verdict {
	return func(*testing.T, jetstream.JetStream) natsjstest.Verdict {
		return natsjstest.Answer([]byte(payload))
	}
}

func dropReaders(t *testing.T, js jetstream.JetStream) natsjstest.Verdict {
	stream, err := js.Stream(t.Context(), natsjs.DeadLetterStream)
	if err != nil {
		t.Errorf("Stream: %v", err)
		return natsjstest.Forward()
	}
	listed := stream.ConsumerNames(t.Context())
	for name := range listed.Name() {
		if err := stream.DeleteConsumer(t.Context(), name); err != nil {
			t.Errorf("DeleteConsumer %s: %v", name, err)
		}
	}
	if err := listed.Err(); err != nil {
		t.Errorf("ConsumerNames: %v", err)
	}
	return natsjstest.Forward()
}

func TestAFailedStepOfTheReadIsReportedAndTheNextAttemptFindsTheLetter(t *testing.T) {
	tests := []struct {
		name    string
		args    failedStep
		wantErr error
	}{
		{
			name: "the server refuses another reader",
			args: failedStep{
				prefix: natsjstest.ConsumerCreateAPIPrefix,
				fail:   answered(noMoreReaders),
			},
			wantErr: jetstream.ErrMaximumConsumersLimit,
		},
		{
			name: "the reader is gone before it is asked",
			args: failedStep{
				prefix: natsjstest.ConsumerNextAPIPrefix,
				fail:   dropReaders,
			},
			wantErr: nats.ErrNoResponders,
		},
		{
			name: "the stream leader cannot confirm",
			args: failedStep{
				prefix: natsjstest.StreamMsgGetAPIPrefix,
				fail:   answered(leaderAway),
			},
			wantErr: &jetstream.APIError{
				ErrorCode: 10008,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster, options := ensured(t)
			proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
			operator := natsjstest.JetStream(t, cluster.URLs()[0])
			queue := letterQueue(natsjstest.JetStream(t, proxy.URL()), options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
			proxy.Intercept(natsjstest.OnceOn(tt.args.prefix, func() natsjstest.Verdict {
				return tt.args.fail(t, operator)
			}))

			_, err := queue.Last(t.Context(), 0)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Last = %v, want %v", err, tt.wantErr)
			}
			wantLast(t, queue, 0, foundAt(2))
		})
	}
}

type streamOf struct {
	jetstream.Stream
	reader jetstream.Consumer
}

func (s streamOf) CreateConsumer(context.Context, jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return s.reader, nil
}

func (streamOf) GetMsg(context.Context, uint64, ...jetstream.GetMsgOpt) (*jetstream.RawStreamMsg, error) {
	return nil, jetstream.ErrMsgNotFound
}

type readerOf struct {
	jetstream.Consumer
	letter jetstream.Msg
}

func (r readerOf) CachedInfo() *jetstream.ConsumerInfo {
	return &jetstream.ConsumerInfo{
		NumPending: 1,
	}
}

func (r readerOf) Next(...jetstream.FetchOpt) (jetstream.Msg, error) {
	return r.letter, nil
}

type letterWithoutPosition struct {
	jetstream.Msg
}

func (letterWithoutPosition) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, jetstream.ErrNotJSMessage
}

func TestALetterWithoutAPositionIsNotTaken(t *testing.T) {
	stream := streamOf{
		reader: readerOf{
			letter: letterWithoutPosition{},
		},
	}

	_, err := lastOn(t.Context(), stream, "dlq.p0")

	if !errors.Is(err, jetstream.ErrNotJSMessage) {
		t.Errorf("lastOn = %v, want ErrNotJSMessage", err)
	}
}

func TestAReaderLeftBehindIsRemovedByTheServer(t *testing.T) {
	js, options := onNATS(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	wantLast(t, queue, 0, foundAt(2))
	stream, err := js.Stream(t.Context(), natsjs.DeadLetterStream)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}

	var got []readerLife
	listed := stream.ListConsumers(t.Context())
	for info := range listed.Info() {
		got = append(got, readerLife{
			Durable:   info.Config.Durable,
			Memory:    info.Config.MemoryStorage,
			IdleAfter: info.Config.InactiveThreshold,
		})
	}

	if err := listed.Err(); err != nil {
		t.Fatalf("ListConsumers: %v", err)
	}
	want := []readerLife{
		{
			Memory:    true,
			IdleAfter: 4 * time.Second,
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("readers on the DLQ mismatch (-want +got):\n%s", diff)
	}
}

type readerLife struct {
	Durable   string
	Memory    bool
	IdleAfter time.Duration
}

func TestTheSeedNeedsNoRightTheRoleLacks(t *testing.T) {
	for _, role := range []string{rights.ProcessorName, rights.AllName} {
		t.Run(role, func(t *testing.T) {
			cluster := rightstest.StartNATS(t, 1)
			rightstest.EnsureStreams(t, cluster.URLs()...)
			proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
			conn := natsunittest.Dial(t, rightstest.ConnOptions(t, role, proxy.URL()))
			js, err := jetstream.New(conn.Feed.NATS)
			if err != nil {
				t.Fatalf("jetstream: %v", err)
			}
			options := testOptions()
			options.Topology = rightstest.Topology()
			queue := letterQueue(js, options)
			if _, err := queue.Last(canceledByAFetch(t, proxy), 0); !errors.Is(err, errNoLetter) {
				t.Fatalf("Last of a fresh DLQ = %v, want errNoLetter", err)
			}
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))

			wantLast(t, queue, 0, foundAt(2))
		})
	}
}
