//go:build linux

package otlp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	refusedFloodServerEnv      = "REFUSED_FLOOD_SERVER"
	refusedFloodConnectionsEnv = "REFUSED_FLOOD_CONNECTIONS"
	refusedFloodHeaderEnv      = "REFUSED_FLOOD_HEADER"
	refusedFloodClientTest     = "-test.run=^TestARefusedFloodClient$"
	refusedFloodRuns           = 8
	refusedFloodFor            = 5 * time.Second
	refusedFloodPauseStep      = time.Second
	refusedFloodPauseWithin    = 2 * time.Second
	refusedFloodQuietTries     = 20
	refusedFloodQuietStep      = 5 * time.Millisecond
	refusedFloodCallTimeout    = 2 * time.Second
	refusedFloodMinStreamRate  = 4
	refusedFloodBodyBytes      = otlp.MaxRecvMsgBytes
	refusedFloodHeaderBytes    = 15 << 10
	refusedFloodPadKey         = "x-pad"
	refusedFloodPadLetter      = "a"
	bytesInMiB                 = 1 << 20
	exitedClientTest           = "-test.run=^$"
)

type childEventCode int32

const (
	childExited  childEventCode = 1
	childKilled  childEventCode = 2
	childDumped  childEventCode = 3
	childStopped childEventCode = 5
)

var (
	errServerNotQuiet    = errors.New("the server did not settle while the client was stopped")
	errUnknownChildEvent = errors.New("waitid reported an unknown child event")
)

type refusedFloodRow struct {
	maxConnections int
	headerBytes    int
}

func TestARefusedFloodStaysWithinTheConnectionsBudget(t *testing.T) {
	floodGated(t)
	tests := []struct {
		name string
		args refusedFloodRow
	}{
		{
			name: "all, no header",
			args: refusedFloodRow{limitOfAllRole, 0},
		},
		{
			name: "all, 15 KiB header",
			args: refusedFloodRow{limitOfAllRole, refusedFloodHeaderBytes},
		},
		{
			name: "ingester, no header",
			args: refusedFloodRow{otlp.DefaultMaxConnections, 0},
		},
		{
			name: "ingester, 15 KiB header",
			args: refusedFloodRow{otlp.DefaultMaxConnections, refusedFloodHeaderBytes},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bound := refusedFloodBound(tt.args.maxConnections)
			for run := range refusedFloodRuns {
				t.Run(fmt.Sprintf("run %d", run+1), func(t *testing.T) {
					peak := refusedFloodPeak(t, tt.args)
					if peak.Grown > bound {
						t.Errorf("%s, run %d: live heap %.2f MiB over the base, bound %.2f MiB",
							tt.name, run+1, inMiB(peak.Grown), inMiB(bound))
					}
					t.Logf("%s, run %d: live heap %.2f MiB over the base, bound %.2f MiB, quiet retries %v",
						tt.name, run+1, inMiB(peak.Grown), inMiB(bound), peak.Retries)
				})
			}
		})
	}
}

type floodPeak struct {
	Grown   int64
	Retries []int
}

func (p floodPeak) with(outcome pauseOutcome, base int64) floodPeak {
	if !outcome.Stopped {
		return p
	}
	return floodPeak{
		Grown:   max(p.Grown, outcome.Snapshot.Heap-base),
		Retries: append(p.Retries, outcome.Snapshot.Retries),
	}
}

type floodCounters struct {
	Connections connlimit.Stats
	Admission   admission.Stats
	Goroutines  int
}

type quietSnapshot struct {
	Heap    int64
	Retries int
}

type pauseOutcome struct {
	Snapshot quietSnapshot
	Stopped  bool
}

type clientExit struct {
	Done chan struct{}
	Err  error
}

type childEvent struct {
	Code childEventCode
	Err  error
}

func (e childEvent) stopped() (bool, error) {
	if errors.Is(e.Err, unix.ECHILD) {
		return false, nil
	}
	if e.Err != nil {
		return false, fmt.Errorf("waitid: %w", e.Err)
	}
	switch e.Code {
	case childStopped:
		return true, nil
	case childExited, childKilled, childDumped:
		return false, nil
	}
	return false, fmt.Errorf("si_code %d: %w", e.Code, errUnknownChildEvent)
}

func refusedFloodBound(maxConnections int) int64 {
	return otlp.ConnectionsHeapBytes(maxConnections) - int64(maxConnections)*otlp.ConnectionHeapBytes
}

func refusedFloodPeak(t *testing.T, row refusedFloodRow) floodPeak {
	t.Helper()
	acceptor := &countingAcceptor{}
	server := startLimited(t, limitedSetup{
		maxConnections: row.maxConnections,
		acceptor:       acceptor.accept,
		clock:          clock.System{},
	})
	slotsTaken(t, *server.gate)
	base := liveHeap()
	client, output := startRefusedFloodClient(t, server.address, row)
	peak, err := peakUntilExit(t.Context(), client, server.counters, base)
	if err != nil {
		t.Fatalf("the flood client process: %v\n%s", err, output.String())
	}
	type outcome struct {
		AcceptorCalls int64
	}
	got := outcome{
		AcceptorCalls: acceptor.calls.Load(),
	}
	if diff := cmp.Diff(outcome{}, got); diff != "" {
		t.Errorf("the refused flood (-want +got):\n%s", diff)
	}
	refusedFloodWorkDone(t, server, row)
	return peak
}

func refusedFloodWorkDone(t *testing.T, server limitedServer, row refusedFloodRow) {
	t.Helper()
	refusals := server.gate.Admission.Stats().Rejected[admission.ReasonSlots]
	streamCalls := refusedFloodMinStreamRate * int(refusedFloodFor/time.Second)
	minimum := uint64(row.maxConnections * otlp.MaxConcurrentStreams * streamCalls)
	if refusals < minimum {
		t.Errorf("the slots refused %d calls, want at least %d: %d connections × %d streams × %d calls in %s",
			refusals, minimum, row.maxConnections, otlp.MaxConcurrentStreams, streamCalls, refusedFloodFor)
	}
	t.Logf("the slots refused %d calls, at least %d wanted", refusals, minimum)
}

func (s limitedServer) counters() floodCounters {
	return floodCounters{
		Connections: s.listener.Stats(),
		Admission:   s.gate.Admission.Stats(),
		Goroutines:  runtime.NumGoroutine(),
	}
}

func peakUntilExit(ctx context.Context, client *exec.Cmd, counters func() floodCounters, base int64) (floodPeak, error) {
	exit := watchExit(client)
	pauses := time.NewTicker(refusedFloodPauseStep)
	defer pauses.Stop()
	var peak floodPeak
	for {
		select {
		case <-exit.Done:
			return peak, exit.Err
		case <-pauses.C:
			outcome, err := pauseClient(ctx, client, exit, counters)
			if err != nil {
				return peak, fmt.Errorf("pause the flood client: %w", err)
			}
			peak = peak.with(outcome, base)
		}
	}
}

func watchExit(client *exec.Cmd) *clientExit {
	exit := &clientExit{
		Done: make(chan struct{}),
	}
	go func() {
		exit.Err = client.Wait()
		close(exit.Done)
	}()
	return exit
}

func pauseClient(
	ctx context.Context,
	client *exec.Cmd,
	exit *clientExit,
	counters func() floodCounters,
) (pauseOutcome, error) {
	paused, cancel := context.WithTimeout(ctx, refusedFloodPauseWithin)
	defer cancel()
	if err := client.Process.Signal(unix.SIGSTOP); err != nil {
		return pauseOutcome{}, clientGoneOr(err)
	}
	stopped, err := awaitStop(paused, client, exit)
	if err != nil || !stopped {
		return pauseOutcome{}, err
	}
	snapshot, quietErr := quietHeap(paused, counters)
	if err := errors.Join(quietErr, client.Process.Signal(unix.SIGCONT)); err != nil {
		return pauseOutcome{}, err
	}
	return pauseOutcome{
		Snapshot: snapshot,
		Stopped:  true,
	}, nil
}

func clientGoneOr(err error) error {
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func awaitStop(ctx context.Context, client *exec.Cmd, exit *clientExit) (bool, error) {
	events := childEvents(client.Process.Pid)
	select {
	case <-exit.Done:
		return false, nil
	case event := <-events:
		return event.stopped()
	case <-ctx.Done():
		killErr := clientGoneOr(client.Process.Kill())
		event := <-events
		return false, errors.Join(ctx.Err(), killErr, event.Err)
	}
}

func childEvents(pid int) <-chan childEvent {
	events := make(chan childEvent, 1)
	go func() {
		events <- waitChild(pid)
	}()
	return events
}

func waitChild(pid int) childEvent {
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WSTOPPED|unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return childEvent{
				Code: childEventCode(info.Code),
				Err:  err,
			}
		}
	}
}

func quietHeap(ctx context.Context, counters func() floodCounters) (quietSnapshot, error) {
	tries := time.NewTicker(refusedFloodQuietStep)
	defer tries.Stop()
	var before, after floodCounters
	for retries := range refusedFloodQuietTries {
		before = counters()
		heap := liveHeap()
		after = counters()
		if before == after {
			return quietSnapshot{
				Heap:    heap,
				Retries: retries,
			}, nil
		}
		select {
		case <-ctx.Done():
			return quietSnapshot{}, fmt.Errorf("try %d, %+v then %+v: %w", retries+1, before, after, ctx.Err())
		case <-tries.C:
		}
	}
	return quietSnapshot{}, fmt.Errorf("%d tries %s apart, last %+v then %+v: %w",
		refusedFloodQuietTries, refusedFloodQuietStep, before, after, errServerNotQuiet)
}

func TestAFloodPauseSnapshotsOnlyAQuietServer(t *testing.T) {
	tests := []struct {
		name        string
		changingFor int
		wantRetries int
		wantErr     error
	}{
		{
			name:        "settles on the second try",
			changingFor: 3,
			wantRetries: 1,
		},
		{
			name:        "never settles",
			changingFor: 2*refusedFloodQuietTries + 1,
			wantErr:     errServerNotQuiet,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reads := 0
			counters := func() floodCounters {
				reads = min(reads+1, tt.changingFor)
				return floodCounters{
					Goroutines: reads,
				}
			}
			snapshot, err := quietHeap(t.Context(), counters)
			if !errors.Is(err, tt.wantErr) || snapshot.Retries != tt.wantRetries {
				t.Errorf("quietHeap: retries %d, error %v; want retries %d, error %v",
					snapshot.Retries, err, tt.wantRetries, tt.wantErr)
			}
		})
	}
}

func TestAFloodPauseEndsTheRowWhenTheClientHasExited(t *testing.T) {
	client := exec.CommandContext(t.Context(), os.Args[0], exitedClientTest)
	if err := client.Start(); err != nil {
		t.Fatalf("start a client that exits at once: %v", err)
	}
	if event := waitChild(client.Process.Pid); event.Err != nil || event.Code != childExited {
		t.Fatalf("the client did not exit: si_code %d, %v", event.Code, event.Err)
	}
	unreaped := &clientExit{
		Done: make(chan struct{}),
	}
	outcome, err := pauseClient(t.Context(), client, unreaped, constantCounters)
	if waitErr := client.Wait(); waitErr != nil {
		t.Errorf("the exited client: %v", waitErr)
	}
	if diff := cmp.Diff(pauseOutcome{}, outcome); diff != "" || err != nil {
		t.Errorf("pause of an exited client: %v (-want +got):\n%s", err, diff)
	}
}

func constantCounters() floodCounters {
	return floodCounters{}
}

func startRefusedFloodClient(t *testing.T, address string, row refusedFloodRow) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	output := &bytes.Buffer{}
	client := exec.CommandContext(t.Context(), os.Args[0], refusedFloodClientTest)
	client.Env = append(os.Environ(),
		refusedFloodServerEnv+"="+address,
		refusedFloodConnectionsEnv+"="+strconv.Itoa(row.maxConnections),
		refusedFloodHeaderEnv+"="+strconv.Itoa(row.headerBytes),
	)
	client.Stdout = output
	client.Stderr = output
	if err := client.Start(); err != nil {
		t.Fatalf("start the flood client process: %v", err)
	}
	return client, output
}

func inMiB(size int64) float64 {
	return float64(size) / bytesInMiB
}

func TestARefusedFloodClient(t *testing.T) {
	address := os.Getenv(refusedFloodServerEnv)
	if address == "" {
		t.Skip("runs only as the client process of TestARefusedFloodStaysWithinTheConnectionsBudget")
	}
	connections := envNumber(t, refusedFloodConnectionsEnv)
	ctx := t.Context()
	if headerBytes := envNumber(t, refusedFloodHeaderEnv); headerBytes > 0 {
		ctx = metadata.AppendToOutgoingContext(ctx, refusedFloodPadKey, strings.Repeat(refusedFloodPadLetter, headerBytes))
	}
	body := &rawMessage{
		Wire: make([]byte, refusedFloodBodyBytes),
	}
	var lock sync.Mutex
	answers := map[codes.Code]int{}
	until := time.Now().Add(refusedFloodFor)
	var streams sync.WaitGroup
	for range connections {
		conn := clientOf(t, address, tokenOfA)
		for range otlp.MaxConcurrentStreams {
			streams.Go(func() {
				for time.Now().Before(until) {
					code := refuseOnce(ctx, conn, body)
					lock.Lock()
					answers[code]++
					lock.Unlock()
				}
			})
		}
	}
	streams.Wait()
	if answers[codes.ResourceExhausted] == 0 {
		t.Errorf("no call was refused with %s: %v", codes.ResourceExhausted, answers)
	}
	t.Logf("%d connections × %d streams: %v", connections, otlp.MaxConcurrentStreams, answers)
}

func refuseOnce(ctx context.Context, conn *grpc.ClientConn, body *rawMessage) codes.Code {
	call, cancel := context.WithTimeout(ctx, refusedFloodCallTimeout)
	defer cancel()
	return status.Code(conn.Invoke(call, exportMethod, body, &rawMessage{}, grpc.ForceCodecV2(rawCodec{})))
}

func envNumber(t *testing.T, name string) int {
	t.Helper()
	number, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		t.Fatalf("%s %q: %v", name, os.Getenv(name), err)
	}
	return number
}
