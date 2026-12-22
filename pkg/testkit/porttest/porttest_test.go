package porttest_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"syscall"
	"testing"

	"google.golang.org/grpc"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	heldAtOnce = 32
)

type failureLog struct {
	testing.TB
	mu       sync.Mutex
	failures []string
}

func (f *failureLog) Helper() {}

func (f *failureLog) Errorf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, fmt.Sprintf(format, args...))
}

func (f *failureLog) Distinct() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Compact(slices.Clone(f.failures))
}

func dial(t *testing.T, address string) error {
	t.Helper()
	var dialer net.Dialer
	connection, err := dialer.DialContext(t.Context(), porttest.Network, address)
	if err != nil {
		return err
	}
	return connection.Close()
}

func assertRefused(t *testing.T, address string) {
	t.Helper()
	if err := dial(t, address); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("dial %s = %v, want %v", address, err, syscall.ECONNREFUSED)
	}
}

func TestRefusedIsRefused(t *testing.T) {
	for _, address := range []string{porttest.Refused, porttest.RefusedOther} {
		t.Run(address, func(t *testing.T) {
			assertRefused(t, address)
		})
	}
}

func TestListenersHeldAtOnceAllAccept(t *testing.T) {
	distinct := map[string]bool{}
	for range heldAtOnce {
		distinct[porttest.Listen(t).Addr().String()] = true
	}

	for address := range distinct {
		if err := dial(t, address); err != nil {
			t.Errorf("dial %s: %v", address, err)
		}
	}
	difftest.Assert(t, "distinct ports", heldAtOnce, len(distinct))
}

type holder struct {
	Closer io.Closer
}

func closeGeneric[T io.Closer](closer T) error {
	return closer.Close()
}

type server interface {
	Serve(listener net.Listener) error
}

func serve(running server, listener net.Listener) <-chan error {
	served := make(chan error, 1)
	go func() {
		served <- running.Serve(listener)
	}()
	return served
}

func logAnswer(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Logf("the early stop answered %v", err)
	}
}

func earlyCloseLine(listener net.Listener) string {
	return "listener " + listener.Addr().String() +
		" closed before the test ended: the kernel may hand its port to another test"
}

func TestACloseBeforeTheEndFailsTheTest(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, listener net.Listener)
	}{
		{
			name: "method value",
			args: func(t *testing.T, listener net.Listener) {
				closeListener := listener.Close
				logAnswer(t, closeListener())
			},
		},
		{
			name: "defer",
			args: func(t *testing.T, listener net.Listener) {
				defer func() {
					logAnswer(t, listener.Close())
				}()
			},
		},
		{
			name: "iife goroutine",
			args: func(t *testing.T, listener net.Listener) {
				var group sync.WaitGroup
				group.Go(func() {
					logAnswer(t, listener.Close())
				})
				group.Wait()
			},
		},
		{
			name: "interface field generic",
			args: func(t *testing.T, listener net.Listener) {
				kept := holder{
					Closer: listener,
				}
				logAnswer(t, closeGeneric(kept.Closer))
			},
		},
		{
			name: "foreign cleanup subtest",
			args: func(t *testing.T, listener net.Listener) {
				t.Run("child", func(t *testing.T) {
					t.Cleanup(func() {
						logAnswer(t, listener.Close())
					})
				})
			},
		},
		{
			name: "http server stops",
			args: func(t *testing.T, listener net.Listener) {
				running := &http.Server{
					Handler: http.NotFoundHandler(),
				}
				served := serve(running, listener)
				logAnswer(t, running.Close())
				logAnswer(t, <-served)
			},
		},
		{
			name: "grpc server stops",
			args: func(t *testing.T, listener net.Listener) {
				running := grpc.NewServer()
				served := serve(running, listener)
				running.Stop()
				logAnswer(t, <-served)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := &failureLog{
				TB: t,
			}
			listener := porttest.Listen(log)

			tt.args(t, listener)

			difftest.Assert(t, "failures", []string{earlyCloseLine(listener)}, log.Distinct())
		})
	}
}

func TestACloseInABenchmarkLoopFailsTheBenchmark(t *testing.T) {
	var want, got []string
	testing.Benchmark(func(b *testing.B) {
		log := &failureLog{
			TB: b,
		}
		for b.Loop() {
			listener := porttest.Listen(log)
			want = []string{earlyCloseLine(listener)}
			logAnswer(t, listener.Close())
			got = log.Distinct()
			b.FailNow()
		}
	})
	difftest.Assert(t, "failures", want, got)
}

func TestACloseInCleanupPasses(t *testing.T) {
	var logs []*failureLog
	t.Run("holder", func(t *testing.T) {
		held := func() net.Listener {
			log := &failureLog{
				TB: t,
			}
			logs = append(logs, log)
			return porttest.Listen(log)
		}
		var late io.Closer
		t.Cleanup(func() {
			logAnswer(t, late.Close())
		})
		late = held()
		running := grpc.NewServer()
		served := serve(running, held())
		t.Cleanup(func() {
			running.GracefulStop()
			logAnswer(t, <-served)
		})
		web := porttest.UnstartedServer(t, http.NotFoundHandler())
		web.Start()
		t.Cleanup(web.Close)
		held()
	})
	for _, log := range logs {
		difftest.Assert(t, "failures", []string{}, log.Distinct())
	}
}

func TestTheEndOfASubtestReleasesItsPort(t *testing.T) {
	var address string
	t.Run("holder", func(t *testing.T) {
		address = porttest.Listen(t).Addr().String()
	})
	assertRefused(t, address)
}

func TestAnUnstartedServerAnswersOnceStarted(t *testing.T) {
	server := porttest.UnstartedServer(t, http.NotFoundHandler())
	server.Start()

	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
	difftest.Assert(t, "status", http.StatusNotFound, response.StatusCode)
}

type listensState struct {
	Open  []string
	Count int
}

func TestListensCountsEveryListenAndNamesTheOpenOnes(t *testing.T) {
	listens := &porttest.Listens{}
	state := func() listensState {
		return listensState{
			Open:  listens.Open(),
			Count: listens.Count(),
		}
	}
	first, err := listens.Listen(t.Context(), porttest.Network, porttest.Loopback)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	address := first.Addr().String()
	_, busyErr := listens.Listen(t.Context(), porttest.Network, address)
	held := state()
	closeErr := first.Close()
	closed := state()

	if !errors.Is(busyErr, syscall.EADDRINUSE) || closeErr != nil {
		t.Errorf("a second listen = %v and close = %v, want %v and nil", busyErr, closeErr, syscall.EADDRINUSE)
	}
	difftest.Assert(t, "while the first listener is held", listensState{
		Open:  []string{address},
		Count: 2,
	}, held)
	difftest.Assert(t, "after its close", listensState{
		Count: 2,
	}, closed)
}

func TestTheLoopbackAddressIsTheLoopbackText(t *testing.T) {
	difftest.Assert(t, "loopback address", porttest.Loopback, porttest.LoopbackAddress().String())
}
