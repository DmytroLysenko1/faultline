package otlp_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	shareMessage        = "ingest token uses its share of request slots, retry later"
	slotsMessage        = "ingest request slots are busy, retry later"
	rateMessage         = "ingest request rate exceeded, retry later"
	eventAdmission      = "otlp.admission.rejected"
	eventTooSlow        = "otlp.export.too_slow"
	releaseWait         = 5 * time.Second
	releasePoll         = time.Millisecond
	notReached          = -1
	grantedTokenID      = "grantedid001"
	admissionRefusals   = 1000
	otherTokensForSlots = 10
	clientDeadline      = 30 * time.Second
)

var errAcceptorFailed = errors.New("acceptor failed")

type gateSetup func(t *testing.T, gate admission.Gate)

func tokenCredentials() []grpc.DialOption {
	return []grpc.DialOption{otlptest.WithTestToken()}
}

func frozenGate(t *testing.T, requestsPerSecond int) *admission.Gate {
	t.Helper()
	books, err := admission.New(otlp.AdmissionLimits(requestsPerSecond), clocktest.NewManual(time.Unix(0, 0)))
	if err != nil {
		t.Fatalf("admission.New: %v", err)
	}
	return &admission.Gate{
		Admission: books,
		Marks:     otlptest.NoMarks{},
	}
}

func holdDirectly(t *testing.T, gate admission.Gate, id credential.ID, count int) {
	t.Helper()
	for index := range count {
		if _, err := gate.Enter(id, nil); err != nil {
			t.Fatalf("%s hold %d: %v", id, index+1, err)
		}
	}
}

func shareSpent(t *testing.T, gate admission.Gate) {
	t.Helper()
	holdDirectly(t, gate, otlptest.TokenID, otlp.RequestSlots)
}

func slotsTaken(t *testing.T, gate admission.Gate) {
	t.Helper()
	for index := range otherTokensForSlots {
		holdDirectly(t, gate, otherToken(index), 1)
	}
}

func rateSpent(t *testing.T, gate admission.Gate) {
	t.Helper()
	release, err := gate.Enter(otlptest.TokenID, nil)
	if err != nil {
		t.Fatalf("spend the only token of the budget: %v", err)
	}
	release()
}

func otherToken(index int) credential.ID {
	return credential.ID(fmt.Sprintf("other%07d", index))
}

type refusalCase struct {
	name  string
	rate  int
	setup gateSetup
	want  statusWant
}

func refusalCases() []refusalCase {
	return []refusalCase{
		{
			name:  "over the share",
			rate:  otlp.MaxRequestsPerSecond,
			setup: shareSpent,
			want: statusWant{
				Code:       codes.ResourceExhausted,
				Message:    shareMessage,
				RetryDelay: time.Second,
			},
		},
		{
			name:  "no free slot",
			rate:  otlp.MaxRequestsPerSecond,
			setup: slotsTaken,
			want: statusWant{
				Code:       codes.ResourceExhausted,
				Message:    slotsMessage,
				RetryDelay: time.Second,
			},
		},
		{
			name:  "the rate budget spent",
			rate:  1,
			setup: rateSpent,
			want: statusWant{
				Code:       codes.ResourceExhausted,
				Message:    rateMessage,
				RetryDelay: time.Second,
			},
		},
	}
}

func statusOf(err error) statusWant {
	st := status.Convert(err)
	return statusWant{
		Code:       st.Code(),
		Message:    st.Message(),
		RetryDelay: retryDelay(st),
	}
}

func TestEveryAdmissionRejectionIsResourceExhaustedWithRetryInfo(t *testing.T) {
	for _, tt := range refusalCases() {
		t.Run(tt.name, func(t *testing.T) {
			acceptor := &countingAcceptor{}
			gate := frozenGate(t, tt.rate)
			tt.setup(t, *gate)
			h := startWith(t, setup{
				acceptor:      acceptor.accept,
				authenticator: otlptest.Admitting(),
				gate:          gate,
				credentials:   tokenCredentials(),
			})
			_, err := h.Client.Export(t.Context(), requestOf(1))
			type outcome struct {
				Status        statusWant
				AcceptorCalls int64
			}
			want := outcome{
				Status: tt.want,
			}
			got := outcome{
				Status:        statusOf(err),
				AcceptorCalls: acceptor.calls.Load(),
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type slotProbe struct {
	gate    *admission.Gate
	entered chan struct{}
	lock    sync.Mutex
	insides []int
}

func (p *slotProbe) record() {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.insides = append(p.insides, p.gate.Admission.Stats().InUse)
}

func (p *slotProbe) seen() []int {
	p.lock.Lock()
	defer p.lock.Unlock()
	if len(p.insides) == 0 {
		return []int{notReached}
	}
	return append([]int(nil), p.insides...)
}

type releaseCase struct {
	name     string
	acceptor func(probe *slotProbe) otlptest.AcceptorFunc
	call     func(t *testing.T, h harness, probe *slotProbe) codes.Code
	want     releaseOutcome
}

type releaseOutcome struct {
	Code         codes.Code
	InsideExport []int
	After        int
	Admitted     uint64
}

func recordingThen(answer func(ctx context.Context) (ingest.AcceptResult, error)) func(probe *slotProbe) otlptest.AcceptorFunc {
	return func(probe *slotProbe) otlptest.AcceptorFunc {
		return func(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
			probe.record()
			return answer(ctx)
		}
	}
}

func enteringThenWaiting(probe *slotProbe) otlptest.AcceptorFunc {
	return func(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
		probe.record()
		close(probe.entered)
		<-ctx.Done()
		return ingest.AcceptResult{}, fmt.Errorf("append: %w", ctx.Err())
	}
}

func exportOne(t *testing.T, h harness, _ *slotProbe) codes.Code {
	t.Helper()
	_, err := h.Client.Export(t.Context(), requestOf(1))
	return status.Code(err)
}

func exportMalformed(t *testing.T, h harness, _ *slotProbe) codes.Code {
	t.Helper()
	return status.Code(sendRaw(t.Context(), h.Conn, append(malformed(), 0xff)))
}

func exportCanceledOnceEntered(t *testing.T, h harness, probe *slotProbe) codes.Code {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var canceling sync.WaitGroup
	canceling.Go(func() {
		select {
		case <-probe.entered:
			cancel()
		case <-ctx.Done():
		}
	})
	_, err := h.Client.Export(ctx, requestOf(1))
	cancel()
	canceling.Wait()
	return status.Code(err)
}

func releaseCases() []releaseCase {
	return []releaseCase{
		{
			name: "accepted",
			acceptor: recordingThen(func(context.Context) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, nil
			}),
			call: exportOne,
			want: releaseOutcome{
				Code:         codes.OK,
				InsideExport: []int{1},
			},
		},
		{
			name: "a malformed protobuf",
			acceptor: recordingThen(func(context.Context) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, nil
			}),
			call: exportMalformed,
			want: releaseOutcome{
				Code:         codes.Internal,
				InsideExport: []int{notReached},
			},
		},
		{
			name: "the acceptor fails",
			acceptor: recordingThen(func(context.Context) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, fmt.Errorf("append: %w", errors.Join(ingest.ErrUnavailable, errAcceptorFailed))
			}),
			call: exportOne,
			want: releaseOutcome{
				Code:         codes.Unavailable,
				InsideExport: []int{1},
			},
		},
		{
			name:     "the client cancels inside the export",
			acceptor: enteringThenWaiting,
			call:     exportCanceledOnceEntered,
			want: releaseOutcome{
				Code:         codes.Canceled,
				InsideExport: []int{1},
			},
		},
		{
			name: "the acceptor's deadline passes",
			acceptor: recordingThen(func(context.Context) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, fmt.Errorf("append: %w", context.DeadlineExceeded)
			}),
			call: exportOne,
			want: releaseOutcome{
				Code:         codes.DeadlineExceeded,
				InsideExport: []int{1},
			},
		},
		{
			name: "the acceptor panics",
			acceptor: recordingThen(func(context.Context) (ingest.AcceptResult, error) {
				panic(journalSecret)
			}),
			call: exportOne,
			want: releaseOutcome{
				Code:         codes.Internal,
				InsideExport: []int{1},
			},
		},
	}
}

func TestEveryAdmittedRPCReleasesItsSlot(t *testing.T) {
	for _, tt := range releaseCases() {
		t.Run(tt.name, func(t *testing.T) {
			probe := &slotProbe{
				gate:    frozenGate(t, otlp.MaxRequestsPerSecond),
				entered: make(chan struct{}),
			}
			h := startWith(t, setup{
				acceptor:      tt.acceptor(probe),
				authenticator: otlptest.Admitting(),
				gate:          probe.gate,
				credentials:   tokenCredentials(),
			})
			code := tt.call(t, h, probe)
			stats := settledStats(t, probe.gate)
			got := releaseOutcome{
				Code:         code,
				InsideExport: probe.seen(),
				After:        stats.InUse,
				Admitted:     stats.Admitted,
			}
			want := tt.want
			want.Admitted = 1
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAClientDeadlinePassingInsideTheExportReleasesTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probe := &slotProbe{
			gate:    frozenGate(t, otlp.MaxRequestsPerSecond),
			entered: make(chan struct{}),
		}
		h := startWith(t, setup{
			acceptor:      enteringThenWaiting(probe),
			authenticator: otlptest.Admitting(),
			gate:          probe.gate,
			credentials:   tokenCredentials(),
		})
		ctx, cancel := context.WithTimeout(t.Context(), clientDeadline)
		defer cancel()

		_, err := h.Client.Export(ctx, requestOf(1))

		stats := settledStats(t, probe.gate)
		got := releaseOutcome{
			Code:         status.Code(err),
			InsideExport: probe.seen(),
			After:        stats.InUse,
			Admitted:     stats.Admitted,
		}
		want := releaseOutcome{
			Code:         codes.DeadlineExceeded,
			InsideExport: []int{1},
			Admitted:     1,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("mismatch (-want +got):\n%s", diff)
		}
	})
}

func settledStats(tb testing.TB, gate *admission.Gate) admission.Stats {
	tb.Helper()
	var stats admission.Stats
	waittest.EventuallyEvery(tb, "an empty admission gate", releaseWait, releasePoll, func() bool {
		stats = gate.Admission.Stats()
		return stats.InUse == 0
	})
	return stats
}

func grantingAnother(ctx context.Context, token string) (ingestauth.Principal, error) {
	principal, err := byToken(ctx, token)
	if err != nil {
		return principal, err
	}
	return ingestauth.Principal{
		TokenID: grantedTokenID,
	}, nil
}

func TestEveryTapOutcomeMovesTheMarkAsRuled(t *testing.T) {
	marked := connlimit.Stats{
		Open:     1,
		Accepted: 1,
		Refused:  1,
	}
	unmarked := connlimit.Stats{
		Open:                   1,
		Accepted:               2,
		EvictedUnauthenticated: 1,
	}
	tests := []struct {
		name string
		args sent
		want connlimit.Stats
	}{
		{
			name: "an admitted token marks",
			args: carrying(bearerPrefix + otlptest.Token),
			want: marked,
		},
		{
			name: "no authorization header",
			args: carrying(),
			want: unmarked,
		},
		{
			name: "another scheme",
			args: carrying(otherSchemePrefix + otlptest.Token),
			want: unmarked,
		},
		{
			name: "a rejected token",
			args: bearing(unknownTokenID),
			want: unmarked,
		},
		{
			name: "a stale directory",
			args: bearing(staleTokenID),
			want: unmarked,
		},
		{
			name: "a broken directory",
			args: bearing(brokenTokenID),
			want: unmarked,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := startLimited(t, limitedSetup{
				maxConnections: 1,
				acceptor:       returning(ingest.AcceptResult{}, nil),
				authenticator:  grantingAnother,
				clock:          clocktest.NewManual(time.Time{}),
			})
			tt.args.exportOn(t, clientWith(t, server.address))
			dialTCP(t, server.address)
			if diff := cmp.Diff(tt.want, decidedOn(t, server.listener, 2)); diff != "" {
				t.Errorf("the connection that sent the request, then a newcomer (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheMarkCarriesTheIDOfTheGrant(t *testing.T) {
	server := startLimited(t, limitedSetup{
		maxConnections: 3,
		acceptor:       returning(ingest.AcceptResult{}, nil),
		authenticator: func(ctx context.Context, token string) (ingestauth.Principal, error) {
			if token == otlptest.TokenOf(staleTokenID) {
				return otlptest.AdmitAsItsID(ctx, token)
			}
			return ingestauth.Principal{
				TokenID: grantedTokenID,
			}, nil
		},
		clock: clocktest.NewManual(time.Time{}),
	})
	for _, id := range []string{tokenOfA, tokenOfB, staleTokenID} {
		if err := exportWithinOn(t.Context(), clientOf(t, server.address, id), connectDeadline); err != nil {
			t.Fatalf("export of %s: %v", id, err)
		}
	}
	dialTCP(t, server.address)
	want := connlimit.Stats{
		Open:             3,
		Accepted:         4,
		EvictedOverShare: 1,
	}
	if diff := cmp.Diff(want, decidedOn(t, server.listener, 4)); diff != "" {
		t.Errorf("two connections of one grant beside another, then a newcomer (-want +got):\n%s", diff)
	}
}

func decidedOn(t *testing.T, listener *connlimit.Listener, connections uint64) connlimit.Stats {
	t.Helper()
	waittest.EventuallyEvery(t, "every connection admitted or refused and every evicted one released", openWithin, openPoll, func() bool {
		stats := listener.Stats()
		return stats.Accepted+stats.Refused == connections && stats.Unreleased == 0
	})
	return listener.Stats()
}

func TestAnUnauthenticatedRequestTakesNoSlotNoRateNoMark(t *testing.T) {
	server := startLimited(t, limitedSetup{
		maxConnections:    1,
		requestsPerSecond: 1,
		acceptor:          returning(ingest.AcceptResult{}, nil),
		authenticator:     byToken,
		clock:             clocktest.NewManual(time.Time{}),
	})
	refusals := []sent{
		carrying(),
		carrying(otherSchemePrefix + otlptest.Token),
		bearing(unknownTokenID),
		bearing(staleTokenID),
	}
	refused := clientWith(t, server.address)
	for _, refusal := range refusals {
		refusal.exportOn(t, refused)
	}
	type outcome struct {
		Stats        admission.Stats
		FirstGranted codes.Code
		Connections  connlimit.Stats
	}
	want := outcome{
		FirstGranted: codes.OK,
		Connections: connlimit.Stats{
			Open:                   1,
			Accepted:               2,
			EvictedUnauthenticated: 1,
		},
	}
	got := outcome{
		Stats:        server.gate.Admission.Stats(),
		FirstGranted: carrying(bearerPrefix+otlptest.Token).exportOn(t, clientWith(t, server.address)).Code(),
		Connections:  decidedOn(t, server.listener, 2),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("four refused requests, then the first granted one from a newcomer (-want +got):\n%s", diff)
	}
}

func TestTheAdmissionLimitsAreTheDesignedOnes(t *testing.T) {
	type pinned struct {
		Limits        admission.Limits
		SlotHoldLimit time.Duration
		Default       int
		Max           int
	}
	want := pinned{
		Limits: admission.Limits{
			Slots:             10,
			MinShare:          2,
			ActiveWindow:      10 * time.Second,
			WaitingWindow:     60 * time.Second,
			RequestsPerSecond: 2000,
		},
		SlotHoldLimit: 15 * time.Second,
		Default:       2000,
		Max:           100_000,
	}
	got := pinned{
		Limits:        otlp.AdmissionLimits(otlp.DefaultRequestsPerSecond),
		SlotHoldLimit: otlp.DefaultOptions(nil, nil).SlotHoldLimit,
		Default:       otlp.DefaultRequestsPerSecond,
		Max:           otlp.MaxRequestsPerSecond,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("admission limits (-want +got):\n%s", diff)
	}
}

func TestTheKeepaliveLimitsAreTheDesignedOnes(t *testing.T) {
	want := map[string]time.Duration{
		"min time": 10 * time.Second,
		"time":     30 * time.Second,
		"timeout":  10 * time.Second,
	}
	settings := otlp.DefaultOptions(nil, nil).Keepalive
	got := map[string]time.Duration{
		"min time": otlp.KeepaliveMinTime,
		"time":     settings.Time,
		"timeout":  settings.Timeout,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("keepalive limits (-want +got):\n%s", diff)
	}
}

type refusalRound struct {
	t     *testing.T
	h     harness
	gate  admission.Gate
	calls int
}

func (r refusalRound) export() {
	r.t.Helper()
	for range r.calls {
		if _, err := r.h.Client.Export(r.t.Context(), requestOf(1)); status.Code(err) != codes.ResourceExhausted {
			r.t.Fatalf("export in a refusal round: %v, want RESOURCE_EXHAUSTED", err)
		}
	}
}

func (r refusalRound) overShare() {
	r.t.Helper()
	var releases []func()
	for {
		release, err := r.gate.Enter(otlptest.TokenID, nil)
		if err != nil {
			break
		}
		releases = append(releases, release)
	}
	r.export()
	for _, release := range releases {
		release()
	}
}

func (r refusalRound) slotsFull() {
	r.t.Helper()
	var releases []func()
	for index := 0; r.gate.Admission.Stats().InUse < otlp.RequestSlots; index++ {
		release, err := r.gate.Enter(otherToken(index), nil)
		if err != nil {
			r.t.Fatalf("fill slot %d: %v", index, err)
		}
		releases = append(releases, release)
	}
	r.export()
	for _, release := range releases {
		release()
	}
}

func (r refusalRound) rateSpent() {
	r.t.Helper()
	for {
		release, err := r.gate.Enter(otlptest.TokenID, nil)
		if err != nil {
			break
		}
		release()
	}
	r.export()
}

func (r refusalRound) run() {
	r.t.Helper()
	r.overShare()
	r.slotsFull()
	r.rateSpent()
}

func admissionWarn(reason string, holder string, held int, suppressed int) map[string]any {
	record := map[string]any{
		"level":               "WARN",
		"msg":                 eventAdmission,
		"reason":              reason,
		"token_id":            otlptest.TokenID,
		"peer":                bufconnPeerString,
		"suppressed_requests": float64(suppressed),
	}
	if holder != "" {
		record["top_holder_id"] = holder
		record["top_holder_held"] = float64(held)
	}
	return record
}

func TestAdmissionRejectionsWriteOneWarnPerReasonPerInterval(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	books, err := admission.New(otlp.AdmissionLimits(otlp.DefaultRequestsPerSecond), clock)
	if err != nil {
		t.Fatalf("admission.New: %v", err)
	}
	gate := &admission.Gate{
		Admission: books,
		Marks:     otlptest.NoMarks{},
	}
	h := startWith(t, setup{
		acceptor:      returning(ingest.AcceptResult{}, nil),
		authenticator: otlptest.Admitting(),
		gate:          gate,
		credentials:   tokenCredentials(),
	})
	refusalRound{
		t:     t,
		h:     h,
		gate:  *gate,
		calls: admissionRefusals,
	}.run()
	clock.Advance(otlp.LogInterval)
	h.Clock.Advance(otlp.LogInterval)
	refusalRound{
		t:     t,
		h:     h,
		gate:  *gate,
		calls: 1,
	}.run()
	want := []map[string]any{
		admissionWarn("share", otlptest.TokenID, 10, 0),
		admissionWarn("slots", string(otherToken(0)), 1, 0),
		admissionWarn("rate", "", 0, 0),
		admissionWarn("share", otlptest.TokenID, 2, admissionRefusals-1),
		admissionWarn("slots", string(otherToken(0)), 1, admissionRefusals-1),
		admissionWarn("rate", "", 0, admissionRefusals-1),
	}
	if diff := cmp.Diff(want, withoutTime(h.Logs.All(t, eventAdmission))); diff != "" {
		t.Errorf("admission warnings (-want +got):\n%s", diff)
	}
}
