package natsjs

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	neverVisible        = -1
	designedWait        = 5 * time.Second
	shortCallerBudget   = 2 * time.Second
	twoHiddenReads      = 300 * time.Millisecond
	readsInDesignedWait = 8
	readsInShortBudget  = 5
	readsAfterARefusal  = 3
	designedLook        = 500 * time.Millisecond
	slowAnswer          = 500 * time.Millisecond
	smallerBytes        = 1 << 20
)

var (
	errBroken = errors.New("stream read broken")
	errNoRoom = errors.New("insufficient storage resources")
)

type laggingStreams struct {
	jetstream.JetStream
	lock          sync.Mutex
	hidden        int
	hiddenAs      error
	hangs         bool
	slowBy        time.Duration
	ownName       bool
	refusal       error
	refusedUpdate error
	config        jetstream.StreamConfig
	reads         int
	updates       int
}

func (l *laggingStreams) Conn() *nats.Conn {
	return &nats.Conn{}
}

func (l *laggingStreams) Stream(ctx context.Context, _ string) (jetstream.Stream, error) {
	if l.hangs {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := answerAfter(ctx, l.slowBy); err != nil {
		return nil, err
	}
	l.lock.Lock()
	defer l.lock.Unlock()
	l.reads++
	if l.hidden != 0 {
		l.hidden--
		return nil, l.hiddenAs
	}
	return &shownStream{info: &jetstream.StreamInfo{Config: l.config}}, nil
}

func (l *laggingStreams) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	if l.ownName {
		return &shownStream{}, nil
	}
	return nil, l.refusal
}

func (l *laggingStreams) UpdateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.updates++
	if l.refusedUpdate != nil {
		return nil, l.refusedUpdate
	}
	return &shownStream{info: &jetstream.StreamInfo{Config: l.config}}, nil
}

func answerAfter(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type shownStream struct {
	jetstream.Stream
	info *jetstream.StreamInfo
}

func (s *shownStream) CachedInfo() *jetstream.StreamInfo {
	return s.info
}

type lagArgs struct {
	create   bool
	ownName  bool
	refusal  error
	hangs    bool
	slowBy   time.Duration
	hidden   int
	hiddenAs error
	budget   time.Duration
}

type lagOutcome struct {
	reads   int
	updates int
	took    time.Duration
}

func TestAJustCreatedStreamIsWaitedForOnlyWhereItCanStillAppear(t *testing.T) {
	tests := []struct {
		name    string
		args    lagArgs
		want    lagOutcome
		wantErr error
		notErr  error
	}{
		{name: "the stream of the other processor appears on the third read",
			args: lagArgs{create: true, hidden: 2},
			want: lagOutcome{reads: 4, updates: 1, took: twoHiddenReads}, notErr: context.DeadlineExceeded},
		{name: "the processor's own stream appears on the third read",
			args: lagArgs{create: true, ownName: true, hidden: 2},
			want: lagOutcome{reads: 3, took: twoHiddenReads}, notErr: context.DeadlineExceeded},
		{name: "a stream that never appears is refused after the designed wait",
			args:    lagArgs{create: true, hidden: neverVisible},
			want:    lagOutcome{reads: readsInDesignedWait, took: designedWait},
			wantErr: errStreamNotVisible, notErr: context.DeadlineExceeded},
		{name: "a caller with less time left hears its own deadline",
			args:    lagArgs{create: true, hidden: neverVisible, budget: shortCallerBudget},
			want:    lagOutcome{reads: readsInShortBudget, took: shortCallerBudget},
			wantErr: context.DeadlineExceeded, notErr: errStreamNotVisible},
		{name: "a final failure while waiting is not rewritten",
			args:    lagArgs{create: true, hidden: neverVisible, hiddenAs: errBroken},
			want:    lagOutcome{reads: 1},
			wantErr: errBroken, notErr: errStreamNotVisible},
		{
			name: "a create refused for room finds the stream of the other processor",
			args: lagArgs{
				create:  true,
				refusal: errNoRoom,
				hidden:  1,
			},
			want: lagOutcome{
				reads:   3,
				updates: 1,
				took:    firstRetryWait,
			},
			notErr: errNoRoom,
		},
		{
			name: "a create refused for room with no such stream says so after a short look",
			args: lagArgs{
				create:  true,
				refusal: errNoRoom,
				hidden:  neverVisible,
			},
			want: lagOutcome{
				reads: readsAfterARefusal,
				took:  designedLook,
			},
			wantErr: errNoRoom,
			notErr:  errStreamNotVisible,
		},
		{name: "a stream seen at plan time and gone is not waited for",
			args:    lagArgs{hidden: neverVisible},
			want:    lagOutcome{reads: 1},
			wantErr: jetstream.ErrStreamNotFound, notErr: errStreamNotVisible},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				streams, next := lagging(tt.args)
				ctx, cancel := callerContext(t, tt.args.budget)
				defer cancel()
				started := time.Now()

				err := writer{
					js: streams,
				}.apply(ctx, next)

				if !errors.Is(err, tt.wantErr) || errors.Is(err, tt.notErr) {
					t.Fatalf("apply = %v, want %v and not %v", err, tt.wantErr, tt.notErr)
				}
				got := lagOutcome{reads: streams.reads, updates: streams.updates, took: time.Since(started)}
				if diff := gocmp.Diff(tt.want, got, gocmp.AllowUnexported(lagOutcome{})); diff != "" {
					t.Errorf("reads, updates, time (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAStreamIsEnsuredOnlyWhenNATSHoldsWhatWasAsked(t *testing.T) {
	smaller := func(config *jetstream.StreamConfig) {
		config.MaxBytes = smallerBytes
	}
	newerVersion := func(config *jetstream.StreamConfig) {
		config.Metadata = map[string]string{
			metaVersion: "2",
		}
	}
	unchanged := func(*jetstream.StreamConfig) {}
	tests := []struct {
		name    string
		args    lagArgs
		holds   func(config *jetstream.StreamConfig)
		refused error
		want    lagOutcome
		wantErr error
	}{
		{
			name:    "NATS refuses the update",
			holds:   unchanged,
			refused: errNoRoom,
			want: lagOutcome{
				reads:   1,
				updates: 1,
			},
			wantErr: errNoRoom,
		},
		{
			name:  "NATS takes the update and holds another limit",
			holds: smaller,
			want: lagOutcome{
				reads:   2,
				updates: 1,
			},
			wantErr: ErrStreamDrift,
		},
		{
			name: "NATS takes the create and holds another limit",
			args: lagArgs{
				create:  true,
				ownName: true,
			},
			holds: smaller,
			want: lagOutcome{
				reads: 1,
			},
			wantErr: ErrStreamDrift,
		},
		{
			name: "a newer provision created the stream in between and is not overwritten",
			args: lagArgs{
				create: true,
			},
			holds: newerVersion,
			want: lagOutcome{
				reads: 1,
			},
			wantErr: ErrStreamDrift,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			streams, next := lagging(tt.args)
			tt.holds(&streams.config)
			streams.refusedUpdate = tt.refused

			err := writer{
				js: streams,
			}.apply(t.Context(), next)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("apply = %v, want %v", err, tt.wantErr)
			}
			got := lagOutcome{
				reads:   streams.reads,
				updates: streams.updates,
			}
			if got != tt.want {
				t.Errorf("reads and updates = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestAStreamThatCannotBeReadIsNotPlanned(t *testing.T) {
	streams, next := lagging(lagArgs{
		hidden:   neverVisible,
		hiddenAs: errBroken,
	})

	got, _, err := planStream(t.Context(), streams, next.want)

	if !errors.Is(err, errBroken) || got.create {
		t.Errorf("planStream = create %t, %v, want no plan and %v", got.create, err, errBroken)
	}
}

func TestAStreamThatNeverAppearsSaysWhyInOneLine(t *testing.T) {
	tests := []struct {
		name string
		args lagArgs
		want string
	}{
		{name: "NATS keeps answering not found", args: lagArgs{create: true, hidden: neverVisible},
			want: jetstream.ErrStreamNotFound.Error()},
		{name: "NATS answers slowly, the window cuts an answer on its way",
			args: lagArgs{create: true, hidden: neverVisible, slowBy: slowAnswer}, want: jetstream.ErrStreamNotFound.Error()},
		{name: "NATS never answers", args: lagArgs{create: true, hangs: true}, want: errNoAnswer.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				streams, next := lagging(tt.args)

				err := writer{
					js: streams,
				}.apply(t.Context(), next)

				got := err.Error()
				if !errors.Is(err, errStreamNotVisible) || strings.Contains(got, "\n") ||
					!strings.Contains(got, tt.want) || strings.Contains(got, context.DeadlineExceeded.Error()) {
					t.Errorf("apply = %q, want not visible in one line naming %q and no deadline", got, tt.want)
				}
			})
		})
	}
}

func lagging(args lagArgs) (*laggingStreams, plan) {
	want := &jetstream.StreamConfig{
		Name:     "JOURNAL_P0",
		Subjects: []string{"journal.p0"},
		Metadata: map[string]string{metaVersion: "1"},
	}
	streams := &laggingStreams{
		hidden:   args.hidden,
		hiddenAs: cmp.Or[error](args.hiddenAs, jetstream.ErrStreamNotFound),
		ownName:  args.ownName,
		refusal:  cmp.Or[error](args.refusal, jetstream.ErrStreamNameAlreadyInUse),
		hangs:    args.hangs,
		slowBy:   args.slowBy,
		config:   *want,
	}
	return streams, plan{want: want, create: args.create}
}

func callerContext(t *testing.T, budget time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	if budget == 0 {
		return context.WithCancel(t.Context())
	}
	return context.WithTimeout(t.Context(), budget)
}
