package otlpunit

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	requestsPerSecond = 2000
	maxConnections    = 64
	httpConnections   = 4
	tokenGrants       = 3
)

func everyInterface() netaddr.ListenAddress {
	return netaddr.ListenAddress{
		Port: "4317",
	}
}

type tokensSource struct {
	otlptest.AuthSource
}

func (tokensSource) TokensGroup(context.Context) slog.Attr {
	return slog.Group("tokens", slog.Int("grants", tokenGrants))
}

func servingConfig(address netaddr.ListenAddress, connections int, logs *logtest.Buffer) *Config {
	return &Config{
		Address:           address,
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    connections,
		MaxGrants:         maxGrants,
		Journal: func() ingest.SpanJournal {
			return otlptest.DiscardJournal{}
		},
		Clock:  clock.System{},
		Logger: logtest.Logger(logs),
	}
}

func withHTTP(config *Config) *Config {
	config.HTTPAddress = porttest.LoopbackAddress()
	config.HTTPMaxConnections = httpConnections
	return config
}

func servingLayer(t *testing.T, connections int, logs *logtest.Buffer) rolestack.Layer {
	t.Helper()
	return servingLayerOn(t, porttest.LoopbackAddress(), connections, logs)
}

func servingLayerOn(t *testing.T, address netaddr.ListenAddress, connections int, logs *logtest.Buffer) rolestack.Layer {
	t.Helper()
	return layerOf(t, servingConfig(address, connections, logs), tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
}

func oneSpanRequest() ptraceotlp.ExportRequest {
	traces := ptrace.NewTraces()
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	resourceSpans.Resource().Attributes().PutStr("service.name", "catalog")
	otlptest.AppendNumberedSpan(resourceSpans.ScopeSpans().AppendEmpty().Spans(), 1)
	return ptraceotlp.NewExportRequestFromTraces(traces)
}

func export(t *testing.T, client ptraceotlp.GRPCClient) {
	t.Helper()
	if _, err := client.Export(t.Context(), oneSpanRequest()); err != nil {
		t.Fatalf("Export: %v", err)
	}
}

func postOneSpan(ctx context.Context, client *http.Client, url string) (int, error) {
	return otlptest.Post(ctx, client, url, oneSpanRequest())
}

func clientOver(t *testing.T, transport *http.Transport) *http.Client {
	t.Helper()
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{
		Transport: transport,
	}
}

func refusedFields(err error) []fielderr.Name {
	return lo.Map(fielderr.Leaves(err), func(leaf *fielderr.Error, _ int) fielderr.Name {
		return leaf.Field
	})
}

func TestTheOTLPLayerRefusesLimitsOutsideTheirRangeBeforeItStarts(t *testing.T) {
	config := withHTTP(servingConfig(porttest.LoopbackAddress(), otlp.MaxMaxConnections+1, &logtest.Buffer{}))
	config.RequestsPerSecond = admission.MinRequestsPerSecond - 1
	config.HTTPMaxConnections = otlp.MaxMaxConnections + 1

	_, err := Layer(config, otlptest.AdmittingSource(t))

	want := []fielderr.Name{otlp.FieldRequestsPerSecond, otlp.FieldMaxConnections, otlp.FieldHTTPMaxConnections}
	difftest.Assert(t, "refused fields", want, refusedFields(err))
}

func TestTheOTLPLayerRefusesOneAddressForBothPorts(t *testing.T) {
	config := withHTTP(servingConfig(unservedAddress(), maxConnections, &logtest.Buffer{}))
	config.HTTPAddress = config.Address

	_, err := Layer(config, otlptest.AdmittingSource(t))

	difftest.Assert(t, "refused fields", []fielderr.Name{otlp.FieldHTTPAddress}, refusedFields(err))
	if !errors.Is(err, netaddr.ErrSameAddress) {
		t.Errorf("Layer: %v, want %v", err, netaddr.ErrSameAddress)
	}
}

func TestTheOTLPLayerRefusesAPlaintextListenerOffLoopbackOrAnUnusablePair(t *testing.T) {
	issued := tlstest.NewAuthority(t).Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	garbage := tlstest.GarbagePEM(t)
	type args struct {
		certFile string
		keyFile  string
	}
	tests := []struct {
		name string
		args args
		want []fielderr.Name
	}{
		{
			name: "every interface without a pair",
			want: []fielderr.Name{otlp.FieldAddress},
		},
		{
			name: "a certificate without its key",
			args: args{
				certFile: issued.CertFile,
			},
			want: []fielderr.Name{otlp.FieldTLSKeyFile},
		},
		{
			name: "a key without its certificate",
			args: args{
				keyFile: issued.KeyFile,
			},
			want: []fielderr.Name{otlp.FieldTLSCertFile},
		},
		{
			name: "a pair without pem data",
			args: args{
				certFile: garbage,
				keyFile:  garbage,
			},
			want: []fielderr.Name{otlp.FieldTLSCertFile},
		},
		{
			name: "a readable pair",
			args: args{
				certFile: issued.CertFile,
				keyFile:  issued.KeyFile,
			},
			want: []fielderr.Name{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := servingConfig(everyInterface(), maxConnections, &logtest.Buffer{})
			config.TLSCertFile = tt.args.certFile
			config.TLSKeyFile = tt.args.keyFile

			_, err := Layer(config, otlptest.AdmittingSource(t))

			difftest.Assert(t, "refused fields", tt.want, refusedFields(err))
		})
	}
}

type listenCounts struct {
	Started int
	Open    []string
}

func TestTheOTLPLayerListensOnlyInStart(t *testing.T) {
	tests := []struct {
		name string
		args func(unit *receiver)
		want string
	}{
		{
			name: "no authenticator",
			args: func(unit *receiver) {
				unit.auth = failingSource{}
			},
			want: "otlp/tap",
		},
		{
			name: "limits that cannot admit",
			args: func(unit *receiver) {
				unit.config.RequestsPerSecond = 0
			},
			want: "otlp/admission",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs, listens := &logtest.Buffer{}, &porttest.Listens{}
			busy := porttest.BusyAddress(t)
			current := servingLayerOn(t, busy, maxConnections, logs)
			unit := current.Unit.(*receiver)
			unit.openListener = listens.Listen
			tt.args(unit)

			rolestacktest.AssertCode(t, rolestacktest.Run(t, logs, current).Stop(), rolestack.ExitFailure, logs)

			difftest.Assert(t, "stage", tt.want, logs.Event(t, rolestack.EventStartFailed)["stage"])
			difftest.Assert(t, "listens", listenCounts{}, listenCounts{
				Started: listens.Count(),
				Open:    listens.Open(),
			})
		})
	}
}

func TestARefusedStartLeavesNoListenerOpen(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	current := servingLayer(t, maxConnections, logs)
	unit := current.Unit.(*receiver)
	unit.openListener = listens.Listen
	unit.config.MaxConnections = 0

	rolestacktest.AssertCode(t, rolestacktest.Run(t, logs, current).Stop(), rolestack.ExitFailure, logs)

	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", stageListen, failed["stage"])
	if !strings.Contains(failed["error"].(string), connlimit.ErrInvalidLimits.Error()) {
		t.Errorf("start failure %v, want %v", failed, connlimit.ErrInvalidLimits)
	}
	logtest.AssertNoLine(t, logs, rolestack.EventListening)
	difftest.Assert(t, "listens", listenCounts{
		Started: 1,
	}, listenCounts{
		Started: listens.Count(),
		Open:    listens.Open(),
	})
}

func TestAFailedHTTPListenClosesTheGRPCListener(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	config := withHTTP(servingConfig(porttest.LoopbackAddress(), maxConnections, logs))
	config.HTTPAddress = porttest.BusyAddress(t)
	current := layerOf(t, config, otlptest.AdmittingSource(t))
	unit := current.Unit.(*receiver)
	unit.openListener = listens.Listen

	rolestacktest.AssertCode(t, rolestacktest.Run(t, logs, current).Stop(), rolestack.ExitFailure, logs)

	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", "otlp/listen_http", failed["stage"])
	if !strings.Contains(failed["error"].(string), "listen otlp "+config.HTTPAddress.String()+": ") {
		t.Errorf("start failure %v, want it to name %s", failed, config.HTTPAddress)
	}
	logtest.AssertNoLine(t, logs, rolestack.EventListening)
	difftest.Assert(t, "listens", listenCounts{
		Started: 2,
		Open:    []string{},
	}, listenCounts{
		Started: listens.Count(),
		Open:    listens.Open(),
	})
	if err := unit.Stop(t.Context()); err != nil {
		t.Errorf("Stop after the refused start: %v", err)
	}
}

type spawnLog struct {
	*rolestacktest.Supervised

	names []string
}

func (s *spawnLog) Spawn(name string, run func() error) {
	s.names = append(s.names, name)
	s.Supervised.Spawn(name, run)
}

func TestAStartedOTLPLayerRunsEveryComponentOfItsPorts(t *testing.T) {
	tests := []struct {
		name string
		args func(config *Config) *Config
		want []string
	}{
		{
			name: "the grpc port alone",
			args: func(config *Config) *Config {
				return config
			},
			want: []string{"otlp", "otlp-fatal"},
		},
		{
			name: "both ports",
			args: withHTTP,
			want: []string{"otlp", "otlp-http", "otlp-fatal"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := tt.args(servingConfig(porttest.LoopbackAddress(), maxConnections, &logtest.Buffer{}))
			unit := layerOf(t, config, otlptest.AdmittingSource(t)).Unit
			spawned := &spawnLog{
				Supervised: rolestacktest.Idle(),
			}

			startErr := unit.Start(t.Context(), spawned)
			stopErr := unit.Stop(t.Context())

			difftest.Assert(t, "spawned components", tt.want, spawned.names)
			if startErr != nil || stopErr != nil {
				t.Errorf("Start = %v and Stop = %v, want nil and nil", startErr, stopErr)
			}
		})
	}
}

type portSet struct {
	Components    []string
	Contributions []string
	Listening     []string
}

func portsOf(current *rolestack.Layer) portSet {
	return portSet{
		Components: current.Components,
		Contributions: lo.Map(current.Contributions(), func(part membudget.Contribution, _ int) string {
			return part.Name
		}),
		Listening: lo.Map(current.Listening(), func(served rolestack.Listening, _ int) string {
			return served.Component
		}),
	}
}

func TestAnEmptyHTTPAddressDisablesHTTPIngest(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	config := servingConfig(porttest.LoopbackAddress(), maxConnections, logs)
	config.HTTPMaxConnections = otlp.MaxMaxConnections + 1
	current := layerOf(t, config, otlptest.AdmittingSource(t))
	current.Unit.(*receiver).openListener = listens.Listen
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	export(t, ptraceotlp.NewGRPCClient(otlptest.Dial(t, address)))

	served := portsOf(&current)
	difftest.Assert(t, "open while serving", []string{address}, listens.Open())
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

	difftest.Assert(t, "ports without an http address", portSet{
		Components:    []string{"otlp", "otlp-fatal"},
		Contributions: []string{"otlp requests", "otlp connections", "admission tokens"},
		Listening:     []string{"otlp"},
	}, served)
}

func TestTheOTLPLayerServesBothPortsUntilStopped(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	current := layerOf(t, withHTTP(servingConfig(porttest.LoopbackAddress(), maxConnections, logs)), tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
	current.Unit.(*receiver).openListener = listens.Listen
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	httpAddress := rolestacktest.ListeningAddress(t, logs.Records(t), ComponentHTTP)
	export(t, ptraceotlp.NewGRPCClient(otlptest.Dial(t, address)))
	status, err := postOneSpan(t.Context(), clientOver(t, &http.Transport{}), "http://"+httpAddress+otlptest.TracesPath)
	if err != nil {
		t.Fatalf("post a span: %v", err)
	}

	served := portsOf(&current)
	difftest.Assert(t, "http status", http.StatusOK, status)
	difftest.Assert(t, "open while serving", []string{address, httpAddress}, listens.Open())
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

	difftest.Assert(t, "open after the stop", []string{}, listens.Open())
	difftest.Assert(t, "ports with an http address", portSet{
		Components:    []string{"otlp", "otlp-http", "otlp-fatal"},
		Contributions: []string{"otlp requests", "otlp connections", "admission tokens", "otlp http connections"},
		Listening:     []string{"otlp", "otlp-http"},
	}, served)
}

func TestACanceledStartServesUntilItsStop(t *testing.T) {
	logs, listens, notify := &logtest.Buffer{}, &porttest.Listens{}, signaltest.NewNotify()
	current := servingLayer(t, maxConnections, logs)
	current.Unit.(*receiver).openListener = func(ctx context.Context, network, address string) (net.Listener, error) {
		listener, err := listens.Listen(ctx, network, address)
		notify.Send()
		<-ctx.Done()
		return listener, err
	}
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{current},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	states := lo.Map(logs.All(t, rolestack.EventState), func(record map[string]any, _ int) any {
		return record["state"]
	})
	difftest.Assert(t, "states", []any{"starting", "draining", "stopped"}, states)
	difftest.Assert(t, "listening lines", 1, len(logs.All(t, rolestack.EventListening)))
	difftest.Assert(t, "listens", listenCounts{
		Started: 1,
	}, listenCounts{
		Started: listens.Count(),
		Open:    listens.Open(),
	})
}

func TestTheOTLPLayerServesUntilStoppedThenClosesItsListener(t *testing.T) {
	logs, listens := &logtest.Buffer{}, &porttest.Listens{}
	current := servingLayer(t, maxConnections, logs)
	current.Unit.(*receiver).openListener = listens.Listen
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	export(t, ptraceotlp.NewGRPCClient(otlptest.Dial(t, address)))
	difftest.Assert(t, "open while serving", []string{address}, listens.Open())

	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

	difftest.Assert(t, "open after the stop", []string{}, listens.Open())
}

func TestTheOTLPLayerNamesTheAddressItCannotListenOn(t *testing.T) {
	logs := &logtest.Buffer{}
	busy := porttest.BusyAddress(t)
	current := servingLayerOn(t, busy, maxConnections, logs)

	rolestacktest.AssertCode(t, rolestacktest.Run(t, logs, current).Stop(), rolestack.ExitFailure, logs)

	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", stageListen, failed["stage"])
	if !strings.Contains(failed["error"].(string), "listen otlp "+busy.String()+": ") {
		t.Errorf("start failure %v, want it to name %s", failed, busy)
	}
}

func TestTheOTLPLayerReportsEveryGroupAfterAnExport(t *testing.T) {
	logs := &logtest.Buffer{}
	current := servingLayer(t, maxConnections, logs)
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	export(t, ptraceotlp.NewGRPCClient(otlptest.Dial(t, address)))

	groups := current.StatsGroups(t.Context())
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

	want := map[string]any{
		"auth": map[string]any{
			"accepted": uint64(1),
			"missing":  uint64(0),
			"header":   uint64(0),
			"failed":   uint64(0),
			"rejected": map[string]any{
				"malformed": uint64(0),
				"unknown":   uint64(0),
				"mismatch":  uint64(0),
				"tenant":    uint64(0),
			},
			"stale_rejections": uint64(0),
			"age_seconds":      float64(0),
			"tokens": map[string]any{
				"grants": int64(tokenGrants),
			},
		},
		"ingest": map[string]any{
			"accepted_spans":       int64(1),
			"rejected_spans":       int64(0),
			"overloaded_responses": int64(0),
			"too_large_responses":  int64(0),
			"empty_requests":       int64(0),
			"undecodable_requests": uint64(0),
		},
		"admission": map[string]any{
			"in_use":        int64(0),
			"active_tokens": int64(1),
			"admitted":      uint64(1),
			"rejected": map[string]any{
				"share": uint64(0),
				"slots": uint64(0),
				"rate":  uint64(0),
			},
			"too_slow": uint64(0),
		},
		"failures": map[string]any{
			"server_errors": uint64(0),
			"panics":        uint64(0),
			"interrupted":   uint64(0),
		},
		"connections": oneConnectionAccepted(1),
	}
	difftest.Assert(t, "stats groups after one export", want, logtest.AttrValues(groups))
}

func oneConnectionAccepted(stillOpen int64) map[string]any {
	return map[string]any{
		"open":                    stillOpen,
		"accepted":                uint64(1),
		"evicted_unauthenticated": uint64(0),
		"evicted_lapsed":          uint64(0),
		"evicted_over_share":      uint64(0),
		"refused":                 uint64(0),
		"refused_unreleased":      uint64(0),
		"unreleased":              int64(0),
	}
}

func TestStatsGroupsIncludeHTTP(t *testing.T) {
	logs := &logtest.Buffer{}
	current := layerOf(t, withHTTP(servingConfig(porttest.LoopbackAddress(), maxConnections, logs)), tokensSource{
		AuthSource: otlptest.AdmittingSource(t),
	})
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), ComponentHTTP)
	status, err := postOneSpan(t.Context(), clientOver(t, &http.Transport{}), "http://"+address+"/nowhere")
	if err != nil {
		t.Fatalf("post to an unknown path: %v", err)
	}
	difftest.Assert(t, "http status", http.StatusNotFound, status)

	var groups map[string]any
	waittest.Eventually(t, "the refused connection closed", func() bool {
		groups = logtest.AttrValues(current.StatsGroups(t.Context()))
		return groups["http_connections"].(map[string]any)["open"] == int64(0)
	})
	stopped := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() {
		for {
			current.StatsGroups(t.Context())
			select {
			case <-stopped:
				return
			default:
			}
		}
	})
	code := running.Stop()
	close(stopped)
	readers.Wait()

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	difftest.Assert(t, "stats groups of the http port", map[string]any{
		"otlp_http": map[string]any{
			"refused": map[string]any{
				"path_not_found":         uint64(1),
				"method_not_allowed":     uint64(0),
				"unsupported_media_type": uint64(0),
				"unsupported_encoding":   uint64(0),
				"body_too_large":         uint64(0),
				"bad_gzip":               uint64(0),
			},
		},
		"http_connections": oneConnectionAccepted(0),
	}, map[string]any{
		"otlp_http":        groups["otlp_http"],
		"http_connections": groups["http_connections"],
	})
}

func TestTheOTLPLayerServesWithinItsConnectionLimit(t *testing.T) {
	logs := &logtest.Buffer{}
	current := servingLayer(t, 1, logs)
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	first := otlptest.DialRaw(t, address)
	if !otlptest.Answers(t, first) {
		t.Fatal("the first connection got no server preface")
	}
	second := otlptest.DialRaw(t, address)
	type want struct {
		SecondServed bool
		FirstClosed  bool
		OpenServing  any
		AfterTheStop map[string]any
	}
	got := want{
		SecondServed: otlptest.Answers(t, second),
		FirstClosed:  otlptest.ClosedByThePeer(t, first),
		OpenServing:  otlptest.Group(t, current.StatsGroups(t.Context()), "connections")["open"],
	}
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	got.AfterTheStop = otlptest.Group(t, current.StatsGroups(t.Context()), "connections")
	difftest.Assert(t, "a silent second connection at the limit of one", want{
		SecondServed: true,
		FirstClosed:  true,
		OpenServing:  int64(1),
		AfterTheStop: map[string]any{
			"open":                    int64(0),
			"accepted":                uint64(2),
			"evicted_unauthenticated": uint64(1),
			"evicted_lapsed":          uint64(0),
			"evicted_over_share":      uint64(0),
			"refused":                 uint64(0),
			"refused_unreleased":      uint64(0),
			"unreleased":              int64(0),
		},
	}, got)
}

func TestTheOTLPLayerKeepsAnAuthenticatedConnectionAgainstANewcomer(t *testing.T) {
	logs := &logtest.Buffer{}
	current := servingLayer(t, 1, logs)
	running := rolestacktest.Run(t, logs, current)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), Component)
	client := ptraceotlp.NewGRPCClient(otlptest.Dial(t, address))
	export(t, client)
	type want struct {
		NewcomerClosed bool
		Exported       bool
		Refused        any
	}
	newcomerClosed := otlptest.ClosedByThePeer(t, otlptest.DialRaw(t, address))
	_, err := client.Export(t.Context(), oneSpanRequest())
	got := want{
		NewcomerClosed: newcomerClosed,
		Exported:       err == nil,
		Refused:        otlptest.Group(t, current.StatsGroups(t.Context()), "connections")["refused"],
	}
	rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)
	difftest.Assert(t, "a newcomer next to the only authenticated connection", want{
		NewcomerClosed: true,
		Exported:       true,
		Refused:        uint64(1),
	}, got)
}

func TestTheOTLPLayerKeepsASignalDuringItsStart(t *testing.T) {
	logs := &logtest.Buffer{}
	current := servingLayer(t, maxConnections, logs)
	notify := signaltest.NewNotify()
	notify.Send()
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{current},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
}

func TestEmptyAndUndecodableRequestsAreCounted(t *testing.T) {
	tests := []struct {
		name      string
		component string
		args      func(t *testing.T, address string, request ptraceotlp.ExportRequest) bool
	}{
		{
			name:      "over gRPC",
			component: Component,
			args: func(t *testing.T, address string, request ptraceotlp.ExportRequest) bool {
				t.Helper()
				_, err := ptraceotlp.NewGRPCClient(otlptest.Dial(t, address)).Export(t.Context(), request)
				return err == nil
			},
		},
		{
			name:      "over HTTP",
			component: ComponentHTTP,
			args: func(t *testing.T, address string, request ptraceotlp.ExportRequest) bool {
				t.Helper()
				client := clientOver(t, &http.Transport{})
				status, err := otlptest.Post(t.Context(), client, "http://"+address+otlptest.TracesPath, request)
				if err != nil {
					t.Fatalf("post: %v", err)
				}
				return status == http.StatusOK
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			current := layerOf(t, withHTTP(servingConfig(porttest.LoopbackAddress(), maxConnections, logs)), tokensSource{
				AuthSource: otlptest.AdmittingSource(t),
			})
			running := rolestacktest.Run(t, logs, current)
			address := rolestacktest.ListeningAddress(t, logs.Records(t), tt.component)

			accepted := []bool{
				tt.args(t, address, oneSpanRequest()),
				tt.args(t, address, ptraceotlp.NewExportRequest()),
				tt.args(t, address, ptraceotlp.NewExportRequestFromTraces(otlptest.NestedValues(otlp.MaxNestingDepth+1))),
			}
			groups := current.StatsGroups(t.Context())
			rolestacktest.AssertCode(t, running.Stop(), rolestack.ExitOK, logs)

			difftest.Assert(t, "one span, no spans and too deep accepted", []bool{true, true, false}, accepted)
			want := map[string]any{
				"accepted_spans":       int64(1),
				"rejected_spans":       int64(0),
				"overloaded_responses": int64(0),
				"too_large_responses":  int64(0),
				"empty_requests":       int64(1),
				"undecodable_requests": uint64(1),
			}
			difftest.Assert(t, "ingest group", want, otlptest.Group(t, groups, "ingest"))
		})
	}
}
