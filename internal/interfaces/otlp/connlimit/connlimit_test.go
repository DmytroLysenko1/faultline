package connlimit_test

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/clock"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
)

const (
	longSilence    = 2 * activeWindow
	parallelVisits = 10
	visitsEach     = 100
	freshRounds    = 200
)

func evictionOfOnly(t *testing.T, serve func(f *fixture)) eviction {
	t.Helper()
	f := newFixture(t, 1)
	f.offer("streams")
	serve(f)
	return evictionAt(f, longSilence)
}

func TestAConnectionWithAnOpenStreamStaysBusy(t *testing.T) {
	tests := []struct {
		name string
		args func(f *fixture)
	}{
		{
			name: "one of two authenticated streams ends",
			args: func(f *fixture) {
				ended := f.serve(f.remoteOf("streams"), "A")
				f.serve(f.remoteOf("streams"), "A")
				ended.Served()
			},
		},
		{
			name: "the first stream ends before the second one is authenticated",
			args: func(f *fixture) {
				ended := f.serve(f.remoteOf("streams"), "A")
				f.listener.Serving(f.remoteOf("streams"))
				ended.Served()
				f.listener.Authenticated(f.remoteOf("streams"), "A")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(eviction{
				Closed: []string{newcomerName},
				Class:  refusedClass,
			}, evictionOfOnly(t, tt.args)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAConnectionWithoutAnAuthenticatedStreamIsNotBusy(t *testing.T) {
	tests := []struct {
		name string
		args func(f *fixture)
		want string
	}{
		{
			name: "a stream that never authenticated",
			args: func(f *fixture) {
				f.listener.Serving(f.remoteOf("streams"))
			},
			want: "unauthenticated",
		},
		{
			name: "a rejected stream on a connection that authenticated before",
			args: func(f *fixture) {
				f.mark("streams", "A")
				f.listener.Serving(f.remoteOf("streams"))
			},
			want: "lapsed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(eviction{
				Closed: []string{"streams"},
				Class:  tt.want,
			}, evictionOfOnly(t, tt.args)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnAuthenticationOutsideABracketShieldsNothing(t *testing.T) {
	if diff := cmp.Diff(eviction{
		Closed: []string{"streams"},
		Class:  "lapsed",
	}, evictionOfOnly(t, func(f *fixture) {
		f.clock.Advance(longSilence)
		f.listener.Authenticated(f.remoteOf("streams"), "A")
		f.listener.Serving(f.remoteOf("streams")).Served()
	})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestAStaleServedDoesNotOverwriteANewerIdleTime(t *testing.T) {
	const later = 5 * time.Second
	f := newFixture(t, 1)
	f.offer("streams")
	stale := f.serve(f.remoteOf("streams"), "A")
	newer := f.serve(f.remoteOf("streams"), "A")
	f.clock.AfterRead = func() {
		f.clock.AfterRead = nil
		f.clock.Advance(later)
		newer.Served()
	}
	stale.Served()
	want := []eviction{
		{
			Closed: []string{newcomerName},
			Class:  refusedClass,
		},
		{
			Closed: []string{"streams"},
			Class:  "lapsed",
		},
	}
	insideTheNewerWindow := evictionAt(f, activeWindow+later/2)
	afterTheNewerWindow := evictionAt(f, activeWindow+later)
	if diff := cmp.Diff(want, []eviction{insideTheNewerWindow, afterTheNewerWindow}); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestParallelVisitsLeaveNoShieldBehind(t *testing.T) {
	want := eviction{
		Closed: []string{"streams"},
		Class:  "lapsed",
	}
	for round := range freshRounds {
		got := evictionOfOnly(t, func(f *fixture) {
			remote := f.remoteOf("streams")
			var visits sync.WaitGroup
			for range parallelVisits {
				visits.Go(func() {
					for range visitsEach {
						f.serve(remote, "A").Served()
					}
				})
			}
			visits.Wait()
		})
		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("round %d mismatch (-want +got):\n%s", round, diff)
		}
	}
}

func benchmarkConnections(b *testing.B, request func(listener *connlimit.Listener, remote net.Addr)) {
	b.Helper()
	f := newFixture(b, limitOfIngester)
	f.listener.Clock = clock.System{}
	remotes := make([]net.Addr, 0, limitOfIngester)
	for range limitOfIngester {
		remotes = append(remotes, f.offer(newcomerName).RemoteAddr())
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for index := 0; pb.Next(); index++ {
			request(f.listener, remotes[index%limitOfIngester])
		}
	})
}

func BenchmarkAuthenticatedOnly(b *testing.B) {
	benchmarkConnections(b, func(listener *connlimit.Listener, remote net.Addr) {
		listener.Authenticated(remote, "A")
	})
}

func BenchmarkTheConnectionBracket(b *testing.B) {
	benchmarkConnections(b, func(listener *connlimit.Listener, remote net.Addr) {
		visit := listener.Serving(remote)
		listener.Authenticated(remote, "A")
		visit.Served()
	})
}
