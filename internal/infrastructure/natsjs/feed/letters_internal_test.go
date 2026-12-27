package feed

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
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
	createdConsumer = "io.nats.jetstream.api.v1.consumer_create_response"
	noMoreReaders   = `{"error":{"code":400,"err_code":10026,"description":"maximum consumers limit reached"}}`
	headerStatus    = "Status"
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
	got, err := queue.Last(boundedAttempt(t), partition)
	if err != nil {
		t.Fatalf("Last of partition %d: %v", partition, err)
	}
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(lastLetter{}, window{})); diff != "" {
		t.Errorf("last letter of partition %d mismatch (-want +got):\n%s", partition, diff)
	}
}

func boundedAttempt(t *testing.T) context.Context {
	t.Helper()
	attempt, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
	t.Cleanup(cancel)
	return attempt
}

func heldBy(err, want error) bool {
	return errors.Is(err, want) && !errors.Is(err, errNoLetter) && !errors.Is(err, errMalformedLetter)
}

func TestTheSeedReadsTheLargestLetterWithoutItsBody(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 7, []byte(garbage)), letterOf(1, 7, make([]byte, record.MaxRecordBytes)))
	var received atomic.Int64
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		received.Add(int64(len(f.Payload)))
		return false
	})

	wantLast(t, queue, 0, foundAt(7))
	small := received.Swap(0)
	wantLast(t, queue, 1, foundAt(7))
	large := received.Load()

	if large > small+natsjs.HeaderBudget {
		t.Errorf("the seed took %d bytes off the wire for a letter of %d and %d for one of %d, want at most %d more", large,
			record.MaxRecordBytes, small, len(garbage), natsjs.HeaderBudget)
	}
}

func TestEachPartitionFindsOnlyItsOwnLetter(t *testing.T) {
	behind, direct, options, proxy := besideAProxy(t)
	queue := letterQueue(behind, options)
	publishLetters(t, queue, letterOf(1, 4, []byte(garbage)), letterOf(0, 2, []byte(garbage)), letterOf(10, 9, []byte(garbage)))

	wantLast(t, queue, 0, foundAt(2))
	wantLast(t, queue, 1, foundAt(4))
	wantLast(t, queue, 10, foundAt(9))
	disturbAnEmptyReader(t, proxy, direct)
	if _, err := queue.Last(boundedAttempt(t), 2); !errors.Is(err, errNoLetter) {
		t.Errorf("Last of a partition without letters = %v, want errNoLetter", err)
	}
}

func TestALetterWithDamagedHeadersIsMalformedNotMissing(t *testing.T) {
	tests := []struct {
		name string
		args nats.Header
	}{
		{
			name: "no headers",
		},
		{
			name: "a word for a window",
			args: nats.Header{
				headerCreated: []string{"1000"},
				headerWindow:  []string{garbage},
			},
		},
		{
			name: "a status 100 and no headers of its own",
			args: nats.Header{
				headerStatus: []string{"100"},
			},
		},
		{
			name: "a status 404 and no headers of its own",
			args: nats.Header{
				headerStatus: []string{"404"},
			},
		},
		{
			name: "a status 408 and no headers of its own",
			args: nats.Header{
				headerStatus: []string{"408"},
			},
		},
		{
			name: "a status 409 and no headers of its own",
			args: nats.Header{
				headerStatus: []string{"409"},
			},
		},
		{
			name: "a status 503 and no headers of its own",
			args: nats.Header{
				headerStatus: []string{"503"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			js, options := onNATS(t)
			queue := letterQueue(js, options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
			publishRaw(t, js, &nats.Msg{
				Subject: options.Topology.DeadLetterSubject(0),
				Header:  tt.args,
				Data:    []byte(garbage),
			})

			_, err := queue.Last(boundedAttempt(t), 0)

			if !errors.Is(err, errMalformedLetter) {
				t.Errorf("Last = %v, want errMalformedLetter", err)
			}
		})
	}
}

func publishRaw(t *testing.T, js jetstream.JetStream, letter *nats.Msg) {
	t.Helper()
	if _, err := js.PublishMsg(t.Context(), letter); err != nil {
		t.Fatalf("publish on %s: %v", letter.Subject, err)
	}
}

func TestAWholeLetterWithAStatusIsRead(t *testing.T) {
	js, options := onNATS(t)
	letter := letterOf(0, 2, []byte(garbage)).message(options.Topology.DeadLetterSubject(0))
	letter.Header.Set(headerStatus, "404")
	publishRaw(t, js, letter)

	wantLast(t, letterQueue(js, options), 0, foundAt(2))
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
			behind, direct, options, proxy := besideAProxy(t)
			queue := letterQueue(behind, options)
			writer := letterQueue(direct, options)
			publishLetters(t, writer, tt.args...)
			proxy.Intercept(natsjstest.OnceOn(natsjstest.StreamMsgGetAPIPrefix, func() natsjstest.Verdict {
				if err := writer.Publish(t.Context(), letterOf(0, 5, []byte(garbage))); err != nil {
					t.Errorf("publish the newer letter: %v", err)
				}
				return natsjstest.Forward()
			}))

			_, err := queue.Last(boundedAttempt(t), 0)

			if !heldBy(err, errNewerLetter) {
				t.Fatalf("Last = %v, want errNewerLetter alone", err)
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

	if !heldBy(err, context.Canceled) {
		t.Fatalf("Last with its answer lost = %v, want context.Canceled", err)
	}
	proxy.Withhold(nil)
	wantLast(t, queue, 0, foundAt(2))
	wantLast(t, queue, 0, foundAt(2))
}

func TestALetterThatDoesNotArriveIsHeldUntilTheAttemptEnds(t *testing.T) {
	tests := []struct {
		name     string
		args     func(t *testing.T, direct jetstream.JetStream)
		wantNext error
	}{
		{
			name: "the letter is lost on the way",
			args: func(*testing.T, jetstream.JetStream) {},
		},
		{
			name:     "the letter is purged on the way",
			args:     purgeLetters,
			wantNext: errNoLetter,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			behind, direct, options, proxy := besideAProxy(t)
			queue := letterQueue(behind, options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
			waiting := loseTheLetter(proxy)
			attempt, cancel := context.WithCancel(t.Context())
			defer cancel()
			ended := make(chan error, 1)
			go func() {
				_, err := queue.Last(attempt, 0)
				ended <- err
			}()

			waiting.Wait()
			if err := behind.Conn().Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			tt.args(t, direct)
			cancel()

			select {
			case err := <-ended:
				if !heldBy(err, context.Canceled) {
					t.Fatalf("Last = %v, want context.Canceled alone", err)
				}
			case <-boundedAttempt(t).Done():
				t.Fatal("Last still waits for the letter after its attempt has ended")
			}
			proxy.Withhold(nil)
			if _, err := queue.Last(boundedAttempt(t), 0); !errors.Is(err, tt.wantNext) {
				t.Errorf("the next Last = %v, want %v", err, tt.wantNext)
			}
		})
	}
}

func loseTheLetter(proxy *natsjstest.Proxy) *sync.WaitGroup {
	var waiting sync.WaitGroup
	waiting.Add(2)
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		letter := strings.HasPrefix(f.Reply, natsjstest.DeliveryPrefix)
		if letter || strings.Contains(string(f.Payload), createdConsumer) {
			waiting.Done()
		}
		return letter
	})
	return &waiting
}

func purgeLetters(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	if err := letterStream(t, js).Purge(t.Context()); err != nil {
		t.Fatalf("purge the DLQ: %v", err)
	}
}

func letterStream(t *testing.T, js jetstream.JetStream) jetstream.Stream {
	t.Helper()
	stream, err := js.Stream(t.Context(), natsjs.DeadLetterStream)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	return stream
}

func TestALetterTheLeaderHasPurgedIsNoLetter(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	purged := letterStream(t, js).CachedInfo()
	purged.State.Msgs = 0
	purged.State.FirstSeq = purged.State.LastSeq + 1
	answer, err := json.Marshal(purged)
	if err != nil {
		t.Fatalf("encode the stream info: %v", err)
	}
	proxy.Intercept(natsjstest.OnceOn(natsjstest.StreamInfoAPIPrefix, func() natsjstest.Verdict {
		return natsjstest.Answer(answer)
	}))

	_, err = queue.Last(boundedAttempt(t), 0)

	if !errors.Is(err, errNoLetter) {
		t.Errorf("Last = %v, want errNoLetter: the leader holds nothing before position %d", err, purged.State.FirstSeq)
	}
}

func TestAFailedStepOfTheReadIsReportedAndTheNextAttemptFindsTheLetter(t *testing.T) {
	tests := []struct {
		name       string
		args       string
		wantPrefix string
		wantErr    error
	}{
		{
			name:       "the server refuses another reader",
			args:       noMoreReaders,
			wantPrefix: natsjstest.ConsumerCreateAPIPrefix,
			wantErr:    jetstream.ErrMaximumConsumersLimit,
		},
		{
			name:       "the stream leader cannot confirm",
			args:       natsjstest.UnavailableAnswer,
			wantPrefix: natsjstest.StreamMsgGetAPIPrefix,
			wantErr: &jetstream.APIError{
				ErrorCode: 10008,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			js, options, proxy := onNATSBehind(t)
			queue := letterQueue(js, options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
			proxy.Intercept(natsjstest.OnceOn(tt.wantPrefix, func() natsjstest.Verdict {
				return natsjstest.Answer([]byte(tt.args))
			}))

			_, err := queue.Last(boundedAttempt(t), 0)

			if !heldBy(err, tt.wantErr) {
				t.Fatalf("Last = %v, want %v alone", err, tt.wantErr)
			}
			wantLast(t, queue, 0, foundAt(2))
		})
	}
}

func readerAskedFor(t *testing.T, proxy *natsjstest.Proxy) *atomic.Pointer[jetstream.ConsumerConfig] {
	t.Helper()
	var asked atomic.Pointer[jetstream.ConsumerConfig]
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if !strings.HasPrefix(f.Subject, natsjstest.ConsumerCreateAPIPrefix) {
			return natsjstest.Forward()
		}
		var request struct {
			Config jetstream.ConsumerConfig `json:"config"`
		}
		if err := json.Unmarshal(f.Payload, &request); err != nil {
			t.Errorf("decode the request %q: %v", f.Payload, err)
		}
		asked.Store(&request.Config)
		return natsjstest.Forward()
	})
	return &asked
}

func publishToReader(t *testing.T, direct jetstream.JetStream, reader *jetstream.ConsumerConfig) {
	t.Helper()
	if err := direct.Conn().Publish(reader.DeliverSubject, []byte(garbage)); err != nil {
		t.Errorf("publish into the inbox of the reader: %v", err)
	}
}

func disturbAnEmptyReader(t *testing.T, proxy *natsjstest.Proxy, direct jetstream.JetStream) {
	t.Helper()
	reader := readerAskedFor(t, proxy)
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		if strings.Contains(string(f.Payload), createdConsumer) {
			publishToReader(t, direct, reader.Load())
		}
		return false
	})
}

func TestAMessageWithoutAPositionIsNotTakenForTheLetter(t *testing.T) {
	behind, direct, options, proxy := besideAProxy(t)
	queue := letterQueue(behind, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	reader := readerAskedFor(t, proxy)
	proxy.Withhold(func(f *natsjstest.Frame) bool {
		if !strings.HasPrefix(f.Reply, natsjstest.DeliveryPrefix) {
			return false
		}
		publishToReader(t, direct, reader.Load())
		return true
	})

	_, err := queue.Last(boundedAttempt(t), 0)

	if !heldBy(err, nats.ErrMsgNoReply) {
		t.Fatalf("Last = %v, want ErrMsgNoReply alone", err)
	}
	proxy.Withhold(nil)
	wantLast(t, queue, 0, foundAt(2))
}

func TestTheReaderIsAskedForInMemoryWithoutAcksAndForFourIdleSeconds(t *testing.T) {
	js, options, proxy := onNATSBehind(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	reader := readerAskedFor(t, proxy)

	wantLast(t, queue, 0, foundAt(2))

	got := *reader.Load()
	got.DeliverSubject = ""
	want := jetstream.ConsumerConfig{
		FilterSubject:     "dlq.p0",
		DeliverPolicy:     jetstream.DeliverLastPolicy,
		AckPolicy:         jetstream.AckNonePolicy,
		HeadersOnly:       true,
		MemoryStorage:     true,
		InactiveThreshold: 4 * time.Second,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("the reader asked for mismatch (-want +got):\n%s", diff)
	}
}

func TestAReadOnAClosedConnectionCreatesNoReader(t *testing.T) {
	js, options := onNATS(t)
	stream := letterStream(t, js)
	js.Conn().Close()

	_, err := letterQueue(js, options).newestHeaders(boundedAttempt(t), stream, options.Topology.DeadLetterSubject(0))

	if !heldBy(err, nats.ErrConnectionClosed) || errors.Is(err, nats.ErrBadSubscription) {
		t.Errorf("newestHeaders = %v, want ErrConnectionClosed from the subscription, before any other step", err)
	}
}

func TestTheReadLeavesNoSubscriptionBehind(t *testing.T) {
	js, options := onNATS(t)
	queue := letterQueue(js, options)
	publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))
	before := js.Conn().NumSubscriptions()

	wantLast(t, queue, 0, foundAt(2))

	if got := js.Conn().NumSubscriptions(); got != before {
		t.Errorf("%d subscriptions after the read, want the %d from before", got, before)
	}
}

func TestTheSeedNeedsNoRightTheRoleLacks(t *testing.T) {
	for _, role := range []string{rights.ProcessorName, rights.AllName} {
		t.Run(role, func(t *testing.T) {
			cluster := rightstest.StartNATS(t, 1)
			rightstest.EnsureStreams(t, cluster.URLs()...)
			conn := natsunittest.Dial(t, rightstest.ConnOptions(t, role, cluster.URLs()...))
			js, err := jetstream.New(conn.Feed.NATS)
			if err != nil {
				t.Fatalf("jetstream: %v", err)
			}
			options := testOptions()
			options.Topology = rightstest.Topology()
			queue := letterQueue(js, options)
			publishLetters(t, queue, letterOf(0, 2, []byte(garbage)))

			wantLast(t, queue, 0, foundAt(2))
		})
	}
}
