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
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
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
	refusedFloodPauses         = int(refusedFloodFor/refusedFloodPauseStep) - 1
	refusedFloodCallTimeout    = 2 * time.Second
	refusedFloodMinStreamRate  = 4
	refusedFloodBodyBytes      = otlp.MaxRecvMsgBytes
	refusedFloodHeaderBytes    = 15 << 10
	refusedFloodPadKey         = "x-pad"
	refusedFloodPadLetter      = "a"
	bytesInMiB                 = 1 << 20
	measuredOS                 = "linux"
	stoppedProcessState        = "State:\tT (stopped)"
)

var errClientNotStopped = errors.New("the flood client ran during the heap snapshot")

type refusedFloodRow struct {
	maxConnections int
	headerBytes    int
}

func TestARefusedFloodStaysWithinTheConnectionsBudget(t *testing.T) {
	floodGated(t)
	if runtime.GOOS != measuredOS {
		t.Skipf("the connections budget is measured on %s, the platform of the pods; %s loopback holds more refused frames",
			measuredOS, runtime.GOOS)
	}
	tests := []struct {
		name string
		args refusedFloodRow
	}{
		{
			name: "all, no header",
			args: refusedFloodRow{otlp.DefaultAllMaxConnections, 0},
		},
		{
			name: "all, 15 KiB header",
			args: refusedFloodRow{otlp.DefaultAllMaxConnections, refusedFloodHeaderBytes},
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
			bound := refusedFloodBound(otlp.ConnectionsHeapBytes, tt.args.maxConnections)
			for run := range refusedFloodRuns {
				t.Run(fmt.Sprintf("run %d", run+1), func(t *testing.T) {
					grown := refusedFloodPeak(t, tt.args)
					if grown > bound {
						t.Errorf("%s, run %d: live heap %.1f MiB over the base, bound %.1f MiB",
							tt.name, run+1, inMiB(grown), inMiB(bound))
					}
					t.Logf("%s, run %d: live heap %.1f MiB over the base, bound %.1f MiB",
						tt.name, run+1, inMiB(grown), inMiB(bound))
				})
			}
		})
	}
}

func refusedFloodBound(budget func(maxConnections int) int64, maxConnections int) int64 {
	return budget(maxConnections) - int64(maxConnections)*otlp.ConnectionHeapBytes
}

func refusedFloodPeak(t *testing.T, row refusedFloodRow) int64 {
	t.Helper()
	acceptor := &countingAcceptor{}
	server := startLimited(t, limitedSetup{
		maxConnections: row.maxConnections,
		acceptor:       acceptor.accept,
		clock:          clock.System{},
	})
	slotsTaken(t, *server.gate)
	refused := func() uint64 {
		return server.gate.Admission.Stats().Rejected[admission.ReasonSlots]
	}
	base := otlptest.HeapInUse()
	client, output := startRefusedFloodClient(t, server.address, row)
	peak, err := peakOverPauses(client, refused)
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
	refusals := refused()
	streamCalls := refusedFloodMinStreamRate * int(refusedFloodFor/time.Second)
	minimum := uint64(row.maxConnections * otlp.MaxConcurrentStreams * streamCalls)
	if refusals < minimum {
		t.Errorf("the slots refused %d calls, want at least %d: %d connections × %d streams × %d calls in %s",
			refusals, minimum, row.maxConnections, otlp.MaxConcurrentStreams, streamCalls, refusedFloodFor)
	}
	t.Logf("the slots refused %d calls, at least %d wanted", refusals, minimum)
	return peak - base
}

func peakOverPauses(client *exec.Cmd, refused func() uint64) (int64, error) {
	pauses := time.NewTicker(refusedFloodPauseStep)
	defer pauses.Stop()
	var peak int64
	for range refusedFloodPauses {
		<-pauses.C
		heap, err := pausedHeap(client.Process, refused)
		if err != nil {
			return 0, errors.Join(err, client.Process.Kill(), client.Wait())
		}
		peak = max(peak, heap)
	}
	return peak, client.Wait()
}

func pausedHeap(client *os.Process, refused func() uint64) (int64, error) {
	if err := client.Signal(syscall.SIGSTOP); err != nil {
		return 0, fmt.Errorf("stop the flood client: %w", err)
	}
	if _, err := syscall.Wait4(client.Pid, nil, syscall.WUNTRACED, nil); err != nil {
		return 0, fmt.Errorf("wait for the flood client to stop: %w", err)
	}
	heap, err := quietHeap(client.Pid, refused)
	return heap, errors.Join(err, client.Signal(syscall.SIGCONT))
}

func quietHeap(clientPID int, refused func() uint64) (int64, error) {
	for {
		before := refused()
		heap := otlptest.HeapInUse()
		if err := stoppedClient(clientPID); err != nil {
			return 0, err
		}
		if refused() == before {
			return heap, nil
		}
	}
}

func stoppedClient(pid int) error {
	processStatus, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return fmt.Errorf("read the state of the flood client: %w", err)
	}
	if !bytes.Contains(processStatus, []byte(stoppedProcessState)) {
		return fmt.Errorf("%w:\n%s", errClientNotStopped, processStatus)
	}
	return nil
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
