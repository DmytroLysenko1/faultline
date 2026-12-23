package otlp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	panicSecret       = "panic-value-must-not-leak"
	panicEvent        = "otlp.panic"
	repeatedPanics    = 5
	shortHoldLimit    = time.Millisecond
	stringPanicType   = "string"
	batchPanickedText = "request spans could not be normalised, do not retry"
)

type acceptFunc func(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error)

func (f acceptFunc) accept(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	return f(ctx, request)
}

type runFixture struct {
	export guardedExport
	gate   *admission.Admission
	logs   *logtest.Buffer
	clock  *clocktest.Manual
}

func newRunFixture(t *testing.T, receiver exportAcceptor) runFixture {
	t.Helper()
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	settings := DefaultOptions(logtest.Logger(logs), clock)
	gate := otlptest.Gate(t, AdmissionLimits(unlimitedRate))
	return runFixture{
		export: guardedExport{
			gate:      NewTap(otlptest.Admitting(), settings),
			admission: gate,
			receiver:  receiver,
			events:    newEvents(settings),
			holdLimit: settings.SlotHoldLimit,
		},
		gate:  gate,
		logs:  logs,
		clock: clock,
	}
}

func (f runFixture) behind(listener *connlimit.Listener) runFixture {
	f.export.connections = listener
	return f
}

func (f runFixture) admittedBy(books *admission.Admission) runFixture {
	f.gate = books
	f.export.admission = books
	return f
}

func (f runFixture) run(t *testing.T, body exportBody) error {
	t.Helper()
	held := verdict{
		principal: ingestauth.Principal{
			TokenID: grantedTokenID,
		},
	}
	_, err := f.export.run(t.Context(), held, body)
	return err
}

func (f runFixture) stickTheLog(t *testing.T) {
	t.Helper()
	unread, stuck := io.Pipe()
	t.Cleanup(func() {
		if err := unread.Close(); err != nil {
			t.Errorf("release the log: %v", err)
		}
	})
	f.export.events.logger = slog.New(slog.NewTextHandler(stuck, nil))
}

func (f runFixture) mustFail(t *testing.T, body exportBody) {
	t.Helper()
	if err := f.run(t, body); err == nil {
		t.Fatalf("run succeeded, want a panic refused")
	}
}

func (f runFixture) handle(t *testing.T, decode func(any) error) (any, error) {
	t.Helper()
	ctx := f.export.gate.decide(t.Context(), metadata.Pairs(authorizationHeader, "Bearer "+otlptest.Token))
	return f.onGRPC().handle(nil, ctx, decode, nil)
}

func (f runFixture) onGRPC() grpcExport {
	return grpcExport{
		export: f.export,
	}
}

func (f runFixture) handleError(t *testing.T, decode func(any) error) error {
	t.Helper()
	_, err := f.handle(t, decode)
	return err
}

func wholeBody() exportBody {
	return exportBody{
		read: func() (ptraceotlp.ExportRequest, error) {
			return ptraceotlp.NewExportRequest(), nil
		},
		abort: func() {},
	}
}

func panickingBody() exportBody {
	return exportBody{
		read: func() (ptraceotlp.ExportRequest, error) {
			panic(panicSecret)
		},
		abort: func() {},
	}
}

func accepting(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	return ingest.AcceptResult{}, nil
}

func executePanicking(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	panic(panicSecret)
}

func batchPanicking(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	return ingest.AcceptResult{}, &ingest.BatchPanicError{
		Panic: &recovery.PanicError{
			Type:  stringPanicType,
			Stack: []byte("goroutine 1 [running]"),
		},
	}
}

func decodeNothing(any) error {
	return nil
}

func decodePanicking(any) error {
	panic(panicSecret)
}

func TestAWatchdogThatFiredRefusesEvenAWholeBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		accepted := 0
		fixture := newRunFixture(t, acceptFunc(func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
			accepted++
			return ingest.AcceptResult{}, nil
		}))
		fixture.export.holdLimit = shortHoldLimit
		aborted := make(chan struct{})
		err := fixture.run(t, exportBody{
			read: func() (ptraceotlp.ExportRequest, error) {
				<-aborted
				return ptraceotlp.NewExportRequest(), nil
			},
			abort: func() {
				close(aborted)
			},
		})
		type outcome struct {
			HeldTooLong bool
			Accepted    int
			TooSlow     uint64
			InUse       int
		}
		want := outcome{
			HeldTooLong: true,
			TooSlow:     1,
		}
		stats := fixture.gate.Stats()
		got := outcome{
			HeldTooLong: errors.Is(err, admission.ErrSlotHeldTooLong),
			Accepted:    accepted,
			TooSlow:     stats.TooSlow,
			InUse:       stats.InUse,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a whole body read after the watchdog fired (-want +got):\n%s", diff)
		}
	})
}

type panicOutcome struct {
	Code         codes.Code
	Message      string
	NextCode     codes.Code
	InUse        int
	Panics       uint64
	Fatal        error
	Records      []map[string]any
	StackLogged  bool
	SecretLogged bool
}

func TestAPanicInExecuteReleasesTheSlotOnBothPorts(t *testing.T) {
	tests := []struct {
		name     string
		receiver acceptFunc
		decode   func(any) error
		want     panicOutcome
	}{
		{
			name:     "a panic in Execute",
			receiver: executePanicking,
			decode:   decodeNothing,
			want: panicOutcome{
				Code:     codes.Internal,
				Message:  "internal error",
				NextCode: codes.OK,
				Panics:   1,
				Fatal:    ErrExecutePanicked,
				Records: []map[string]any{
					{
						"kind": "execute",
						"type": stringPanicType,
					},
				},
				StackLogged: true,
			},
		},
		{
			name:     "a panic while decoding",
			receiver: accepting,
			decode:   decodePanicking,
			want: panicOutcome{
				Code:     codes.Internal,
				Message:  "internal error",
				NextCode: codes.OK,
				Panics:   1,
				Records: []map[string]any{
					{
						"kind": "read",
						"type": stringPanicType,
					},
				},
				StackLogged: true,
			},
		},
		{
			name:     "a poisoned batch",
			receiver: batchPanicking,
			decode:   decodeNothing,
			want: panicOutcome{
				Code:     codes.InvalidArgument,
				Message:  batchPanickedText,
				NextCode: codes.OK,
				Panics:   1,
				Records: []map[string]any{
					{
						"kind": "batch",
						"type": stringPanicType,
					},
				},
				StackLogged: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, panicOnce(t, tt.receiver, tt.decode), cmpopts.EquateErrors()); diff != "" {
				t.Errorf("a request that panics, then a request that does not (-want +got):\n%s", diff)
			}
		})
	}
}

func panicOnce(t *testing.T, receiver acceptFunc, decode func(any) error) panicOutcome {
	t.Helper()
	fixture := newRunFixture(t, receiver)
	failed := status.Convert(fixture.handleError(t, decode))
	fixture.export.receiver = acceptFunc(accepting)
	next := fixture.handleError(t, decodeNothing)
	records := fixture.logs.All(t, panicEvent)
	return panicOutcome{
		Code:         failed.Code(),
		Message:      failed.Message(),
		NextCode:     status.Code(next),
		InUse:        fixture.gate.Stats().InUse,
		Panics:       fixture.export.events.panicCount.Load(),
		Fatal:        fixture.export.events.panicOutcome(),
		Records:      logtest.Picked(records, "kind", "type"),
		StackLogged:  len(records) == 1 && records[0]["stack"] != "",
		SecretLogged: strings.Contains(fixture.logs.String(), panicSecret),
	}
}

func TestAGoroutineExitReleasesTheSlot(t *testing.T) {
	exitingBody := wholeBody()
	exitingBody.read = func() (ptraceotlp.ExportRequest, error) {
		runtime.Goexit()
		return ptraceotlp.NewExportRequest(), nil
	}
	tests := []struct {
		name     string
		receiver acceptFunc
		body     exportBody
	}{
		{
			name:     "while reading the body",
			receiver: accepting,
			body:     exitingBody,
		},
		{
			name: "in Execute",
			receiver: func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
				runtime.Goexit()
				return ingest.AcceptResult{}, nil
			},
			body: wholeBody(),
		},
	}
	type outcome struct {
		Exited   bool
		Admitted uint64
		InUse    int
	}
	want := outcome{
		Exited:   true,
		Admitted: 1,
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newRunFixture(t, tt.receiver)
			recorder := &waittest.FatalRecorder{
				TB: t,
			}
			exited := recorder.Stopped(func() {
				if err := fixture.run(t, tt.body); err != nil {
					t.Errorf("run returned %v, want the goroutine gone", err)
				}
			})
			stats := fixture.gate.Stats()
			got := outcome{
				Exited:   exited,
				Admitted: stats.Admitted,
				InUse:    stats.InUse,
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("a request whose goroutine exits (-want +got):\n%s", diff)
			}
		})
	}
}

type throttledPanics struct {
	Panics      uint64
	FirstWindow []map[string]any
	NextWindow  []map[string]any
}

func TestARepeatedPanicLogsOncePerWindowPerKind(t *testing.T) {
	tests := []struct {
		name     string
		receiver acceptFunc
		body     func() exportBody
		kind     string
	}{
		{
			name:     "a poisoned batch",
			receiver: batchPanicking,
			body:     wholeBody,
			kind:     "batch",
		},
		{
			name:     "a panic while reading",
			receiver: accepting,
			body:     panickingBody,
			kind:     "read",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newRunFixture(t, tt.receiver)
			for range repeatedPanics {
				fixture.mustFail(t, tt.body())
			}
			firstWindow := logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "suppressed_requests")
			fixture.clock.Advance(LogInterval)
			fixture.mustFail(t, tt.body())
			want := throttledPanics{
				Panics: repeatedPanics + 1,
				FirstWindow: []map[string]any{
					{
						"kind":                tt.kind,
						"suppressed_requests": float64(0),
					},
				},
				NextWindow: []map[string]any{
					{
						"kind":                tt.kind,
						"suppressed_requests": float64(0),
					},
					{
						"kind":                tt.kind,
						"suppressed_requests": float64(repeatedPanics - 1),
					},
				},
			}
			got := throttledPanics{
				Panics:      fixture.export.events.panicCount.Load(),
				FirstWindow: firstWindow,
				NextWindow:  logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "suppressed_requests"),
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("five panics in one window, then one in the next (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadPanicsDoNotSilenceAnExecutePanic(t *testing.T) {
	fixture := newRunFixture(t, acceptFunc(executePanicking))
	for range repeatedPanics {
		fixture.mustFail(t, panickingBody())
	}
	err := fixture.run(t, wholeBody())
	want := []map[string]any{
		{
			"kind": "read",
		},
		{
			"kind": "execute",
		},
	}
	if diff := cmp.Diff(want, logtest.Picked(fixture.logs.All(t, panicEvent), "kind")); diff != "" {
		t.Errorf("five read panics, then an Execute panic in the same window (-want +got):\n%s", diff)
	}
	if !errors.Is(err, errPanic) {
		t.Errorf("err = %v, want errPanic in its chain", err)
	}
}

func TestAnExecutePanicIsFatalWhileTheLogIsStuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newRunFixture(t, acceptFunc(executePanicking))
		fixture.stickTheLog(t)
		go func() {
			if err := fixture.run(t, wholeBody()); !errors.Is(err, errPanic) {
				t.Errorf("err = %v, want errPanic in its chain", err)
			}
		}()
		synctest.Wait()
		if err := fixture.export.events.panicOutcome(); !errors.Is(err, ErrExecutePanicked) {
			t.Errorf("the panic outcome is %v while the log is stuck, want %v", err, ErrExecutePanicked)
		}
	})
}
