package otlp_test

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const (
	heldConnections       = 64
	heldStreams           = heldConnections * otlp.MaxConcurrentStreams
	heldBodyBytes         = 4 << 20
	heldStreamHeapBytes   = 80 << 10
	heldArrivalDeadline   = time.Minute
	heldSettle            = time.Second
	heldClientAddressEnv  = "HELD_STREAMS_SERVER"
	heldClientTest        = "-test.run=^TestAStreamBeforeItsSlotClient$"
	heldClientCallTimeout = time.Hour
)

func TestAStreamBeforeItsSlotCostsAtMostTheWindow(t *testing.T) {
	if os.Getenv(heldClientAddressEnv) != "" {
		t.Skip("the client process runs TestAStreamBeforeItsSlotClient only")
	}
	listener := porttest.Listen(t)
	release := make(chan struct{})
	blocking := &clocktest.Hooked{
		Manual: clocktest.NewManual(time.Time{}),
	}
	books, err := admission.New(otlp.AdmissionLimits(otlp.MaxRequestsPerSecond), blocking)
	if err != nil {
		t.Fatalf("admission.New: %v", err)
	}
	blocking.AfterRead = func() {
		<-release
	}
	var authenticated atomic.Int64
	settings := options(&logtest.Buffer{}, clocktest.NewManual(time.Time{}))
	serveGuarded(t, returning(ingest.AcceptResult{}, nil), otlp.Guards{
		Tap: otlp.NewTap(otlptest.AuthenticatorFunc(func(ctx context.Context, token string) (ingestauth.Principal, error) {
			authenticated.Add(1)
			return otlptest.AdmitToken(ctx, token)
		}), settings),
		Admission: books,
		GRPC:      unlimited(t, listener),
	}, settings)
	before := heaptest.InUse()
	client := startHeldClient(t, listener.Addr().String())
	waitForHeldStreams(t, &authenticated)
	time.Sleep(heldSettle)
	perStream := (heaptest.InUse() - before) / heldStreams
	stopHeldClient(t, client)
	close(release)
	if perStream > heldStreamHeapBytes {
		t.Errorf("%d streams held before their slot cost %d B of live heap each, want at most %d B",
			heldStreams, perStream, heldStreamHeapBytes)
	}
}

func startHeldClient(t *testing.T, address string) *exec.Cmd {
	t.Helper()
	client := exec.CommandContext(t.Context(), os.Args[0], heldClientTest)
	client.Env = append(os.Environ(), heldClientAddressEnv+"="+address)
	if err := client.Start(); err != nil {
		t.Fatalf("start the client process: %v", err)
	}
	return client
}

func stopHeldClient(t *testing.T, client *exec.Cmd) {
	t.Helper()
	if err := client.Process.Kill(); err != nil {
		t.Errorf("kill the client process: %v", err)
	}
	if err := client.Wait(); err == nil {
		t.Errorf("the client process exited by itself")
	}
}

func waitForHeldStreams(t *testing.T, authenticated *atomic.Int64) {
	t.Helper()
	waittest.EventuallyEvery(t, "every held stream at the gate", heldArrivalDeadline, releasePoll, func() bool {
		return authenticated.Load() >= heldStreams
	})
}

func TestAStreamBeforeItsSlotClient(t *testing.T) {
	address := os.Getenv(heldClientAddressEnv)
	if address == "" {
		t.Skip("runs only as the client process of TestAStreamBeforeItsSlotCostsAtMostTheWindow")
	}
	body := &rawMessage{
		Wire: make([]byte, heldBodyBytes),
	}
	var calls sync.WaitGroup
	for range heldConnections {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), otlptest.WithTestToken())
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		for range otlp.MaxConcurrentStreams {
			calls.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), heldClientCallTimeout)
				defer cancel()
				if err := conn.Invoke(ctx, exportMethod, body, &rawMessage{}, grpc.ForceCodecV2(rawCodec{})); err != nil {
					t.Logf("held call: %v", err)
				}
			})
		}
	}
	calls.Wait()
	t.Errorf("every held call to %s returned, want them held until the process is killed", address)
}
