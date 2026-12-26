package profiling

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	dayLongProfile = "/debug/pprof/profile?seconds=86400"
	heapProfile    = "/debug/pprof/heap"
	stacksSize     = 1 << 20
	patientGrace   = 20 * time.Second

	fieldOther fielderr.Name = "other.Address"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type answer struct {
	Status int
	Body   bool
	Err    error
}

type client struct {
	base string
	http *http.Client
}

func newClient(t *testing.T, logs *logtest.Buffer) *client {
	t.Helper()
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	return &client{
		base: "http://" + rolestacktest.ListeningAddress(t, logs.Records(t), Component),
		http: &http.Client{
			Transport: transport,
		},
	}
}

func (c *client) get(ctx context.Context, path string) answer {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, http.NoBody)
	if err != nil {
		return answer{
			Err: err,
		}
	}
	response, err := c.http.Do(request)
	if err != nil {
		return answer{
			Err: err,
		}
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	return answer{
		Status: response.StatusCode,
		Body:   len(body) > 0,
		Err:    err,
	}
}

func (c *client) startDayLongProfile(ctx context.Context, t *testing.T) <-chan answer {
	t.Helper()
	profiled := make(chan answer, 1)
	go func() {
		profiled <- c.get(ctx, dayLongProfile)
	}()
	waittest.Eventually(t, "the profile runs", profileRuns)
	return profiled
}

func profileRuns() bool {
	stacks := make([]byte, stacksSize)
	return bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("net/http/pprof.Profile("))
}

func (c *client) awaitHeapStatus(t *testing.T, what string, status int) {
	t.Helper()
	waittest.Eventually(t, what, func() bool {
		return c.get(t.Context(), heapProfile).Status == status
	})
}

func enabledLayer(t *testing.T, address netaddr.ListenAddress, logs *logtest.Buffer) rolestack.Layer {
	t.Helper()
	layers, err := Layers(&Config{
		Address: address,
		Logger:  logtest.Logger(logs),
	})
	if err != nil {
		t.Fatalf("Layers: %v", err)
	}
	if len(layers) != 1 {
		t.Fatalf("%d layers, want 1", len(layers))
	}
	return layers[0]
}

func patientLayer(t *testing.T, logs *logtest.Buffer) rolestack.Layer {
	t.Helper()
	layer := enabledLayer(t, porttest.LoopbackAddress(), logs)
	layer.Unit.(*unit).grace = patientGrace
	layer.StopBudget = httpstop.StopBudget(patientGrace)
	return layer
}

func TestAStopEndsARunningProfileAndItsClientGetsWhatWasRecorded(t *testing.T) {
	logs := &logtest.Buffer{}
	running := rolestacktest.Run(t, logs, patientLayer(t, logs))
	profiled := newClient(t, logs).startDayLongProfile(t.Context(), t)

	code := running.Stop()

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	difftest.Assert(t, "the shortened profile", answer{
		Status: http.StatusOK,
		Body:   true,
	}, <-profiled)
	logtest.AssertNoLine(t, logs, rolestack.EventForcedStop)
}

func TestASecondProfileIsRefusedAndTheFirstGoesOn(t *testing.T) {
	logs := &logtest.Buffer{}
	running := rolestacktest.Run(t, logs, patientLayer(t, logs))
	profiles := newClient(t, logs)
	first := profiles.startDayLongProfile(t.Context(), t)

	second := profiles.get(t.Context(), "/debug/pprof/profile?seconds=1")

	difftest.Assert(t, "the second profile", answer{
		Status: http.StatusServiceUnavailable,
		Body:   true,
	}, second)
	difftest.Assert(t, "the first profile still runs", 0, len(first))
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	difftest.Assert(t, "status of the first profile", http.StatusOK, (<-first).Status)
}

func TestAProfileEndsWhenItsClientLeaves(t *testing.T) {
	logs := &logtest.Buffer{}
	running := rolestacktest.Run(t, logs, patientLayer(t, logs))
	profiles := newClient(t, logs)
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	profiled := profiles.startDayLongProfile(ctx, t)

	leave()

	profiles.awaitHeapStatus(t, "the next profile is served", http.StatusOK)
	difftest.Assert(t, "status the gone client saw", 0, (<-profiled).Status)
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
}

func TestABusyPortFailsTheStartWithTheAddress(t *testing.T) {
	logs := &logtest.Buffer{}
	busy := porttest.BusyAddress(t)

	running := rolestacktest.Run(t, logs, enabledLayer(t, busy, logs))

	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitFailure, logs)
	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", any("pprof/listen"), failed["stage"])
	if want := "listen pprof " + busy.String() + ": "; !strings.Contains(failed["error"].(string), want) {
		t.Errorf("start failure %v, want it to contain %q", failed["error"], want)
	}
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}

func TestAnEmptyAddressBuildsNoLayer(t *testing.T) {
	layers, err := Layers(&Config{})

	difftest.Assert(t, "error", nil, err)
	difftest.Assert(t, "layers", 0, len(layers))
}

func TestAnAddressOtherProgramsCouldReachOrShareIsRefused(t *testing.T) {
	other := netaddr.Listener{
		Field: fieldOther,
		Address: netaddr.ListenAddress{
			Host: "0.0.0.0",
			Port: "8080",
		},
	}
	tests := []struct {
		name string
		args netaddr.ListenAddress
		want []string
	}{
		{
			name: "every interface",
			args: netaddr.ListenAddress{
				Host: "0.0.0.0",
				Port: "6060",
			},
			want: []string{
				`profiling.Address: "0.0.0.0:6060" is not a loopback IP literal, profiles are served inside the pod only`,
			},
		},
		{
			name: "a name instead of an address",
			args: netaddr.ListenAddress{
				Host: "localhost",
				Port: "6060",
			},
			want: []string{
				`profiling.Address: "localhost:6060" is not a loopback IP literal, profiles are served inside the pod only`,
			},
		},
		{
			name: "the port of another listener",
			args: netaddr.ListenAddress{
				Host: "127.0.0.1",
				Port: "8080",
			},
			want: []string{
				`profiling.Address: "127.0.0.1:8080" shares port 8080 and must differ from other.Address ("0.0.0.0:8080")`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Layers(&Config{
				Address: tt.args,
				Others:  []netaddr.Listener{other},
			})

			difftest.Assert(t, "refusals", tt.want, fielderrtest.Render(err))
		})
	}
}
