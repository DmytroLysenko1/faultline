package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	refusedWithin     = time.Second
	ingesterBudgetMiB = 654.830078125
	allWorstBytes     = 1_406_375_305
	budgetMiB         = float64(size.MiB)
)

func ingesterOn(t *testing.T, urls []string) (*ingesterSetup, string, string) {
	t.Helper()
	rules, err := routerules.LoadFile("")
	if err != nil {
		t.Fatalf("rules: %v", err)
	}
	api, otlpAddress := porttest.Free(t), porttest.Free(t)
	setup := &ingesterSetup{
		Config: Config{
			APIAddr:    api,
			OTLPAddr:   otlpAddress,
			RouteRules: rules.Rules,
		},
		Ingest:  testIngest(),
		NATS:    *natsSetup(t, rights.IngesterName, urls...),
		Journal: *testJournalOptions(),
		Clock:   clock.System{},
	}
	return setup, api, otlpAddress
}

func serveIngester(
	t *testing.T,
	setup *ingesterSetup,
	logs *logtest.Buffer,
) (*signaltest.Notify, <-chan rolestack.ExitCode, *rolestack.Lifecycle) {
	t.Helper()
	grantTestToken(t, setup.Journal.Tenant, setup.NATS.URLs...)
	return launchIngester(t, setup, logs)
}

func launchIngester(
	t *testing.T,
	setup *ingesterSetup,
	logs *logtest.Buffer,
) (*signaltest.Notify, <-chan rolestack.ExitCode, *rolestack.Lifecycle) {
	t.Helper()
	notify := signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	stack := rolestacktest.With(stackOf(t)(ingesterStack(setup, life, logtest.Logger(logs))), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	return notify, done, life
}

func TestIngesterStopOrder(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup, _, _ := ingesterOn(t, cluster.URLs())
	notify, done, life := serveIngester(t, setup, logs)
	waittest.Eventually(t, "serving", life.Served)

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	stopped := logtest.Values(logs.All(t, rolestack.EventLayerStopped), "layer")
	difftest.Assert(t, "stop order", []any{"otlp", "journal", "directory", "stats", "conn", "http", "tracing"}, stopped)
	want := []string{"starting", "connecting", "serving", "draining", rolestacktest.TimelineFinalStats, "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, logs))
	final := logs.All(t, rolestack.EventPipelineStats)
	if _, found := final[len(final)-1]["ingest"]; !found {
		t.Errorf("the final pipeline.stats has no ingest group: %v", final[len(final)-1])
	}
}

func TestOTLPBeforeServingIsRefusedNotHung(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	logs := &logtest.Buffer{}
	setup, api, otlpAddress := ingesterOn(t, cluster.URLs())
	notify, done, _ := serveIngester(t, setup, logs)
	waittest.Eventually(
		t,
		"waiting for the streams",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingStreams)),
	)

	began := time.Now()
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), porttest.Network, otlpAddress)
	took := time.Since(began)

	if err == nil {
		closeQuietly(t, conn)
		t.Fatal("the OTLP port accepted a connection before the ingester serves")
	}
	if !errors.Is(err, syscall.ECONNREFUSED) || took > refusedWithin {
		t.Errorf("dial OTLP before serving = %v after %s, want refused at once", err, took)
	}
	difftest.Assert(t, "health and readiness while waiting", []int{http.StatusOK, http.StatusServiceUnavailable}, []int{
		statusOf(t, api, healthPath),
		statusOf(t, api, readyPath),
	})
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", natsunit.StageAwaitStreams, logs.Event(t, rolestack.EventStartCanceled)["stage"])
}

func closeQuietly(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}

func TestEveryRoleFitsItsMemoryBudgetAtDefaults(t *testing.T) {
	current := &process{
		Lookup: environment(withIdentity(t, map[string]string{
			envNATSURL: testNATSURL,
		}, rights.IngesterName)),
		Hostname: podHostname,
	}
	setup, err := loadIngester(current, clock.System{})
	if err != nil {
		t.Fatalf("loadIngester: %v", err)
	}
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))

	parts := stackOf(t)(ingesterStack(&setup, life, logtest.Logger(logs))).Contributions()

	difftest.Assert(t, "ingester MiB", ingesterBudgetMiB, float64(membudget.Total(parts))/budgetMiB)
	if err := membudget.Check(parts, defaultMemoryLimit); err != nil {
		t.Errorf("the ingester does not fit the default GOMEMLIMIT: %v", err)
	}
	want := "otlp requests 440.0 MiB, otlp connections 145.0 MiB, records before pubAck 60.0 MiB, nats connections 8.5 MiB, " +
		"token directory 0.8 MiB, admission tokens 0.4 MiB"
	difftest.Assert(t, "breakdown", want, membudget.Breakdown(parts))

	everything := allContributions(t, map[string]string{})
	difftest.Assert(t, "all bytes", int64(allWorstBytes), membudget.Total(everything))
	if err := membudget.Check(everything, defaultMemoryLimit); err != nil {
		t.Errorf("all does not fit the default GOMEMLIMIT: %v", err)
	}
}

func TestTheIngesterCommandRefusesItsConfigWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "no NATS url",
			args: map[string]string{},
			want: "NATS_URL: required",
		},
		{
			name: "credentials in the url never reach the log",
			args: map[string]string{
				envNATSURL: userinfoURL,
			},
			want: "NATS_URL: url 1 carries credentials, put them in NATS_CREDS_FILE",
		},
		{
			name: "a url that does not parse never reaches the log",
			args: map[string]string{
				envNATSURL: "nats://faultline:" + secretMarker + "@[::1",
			},
			want: "NATS_URL: url 1 must be nats://host:port or tls://host:port",
		},
		{
			name: "a memory limit below the ingester's worst case",
			args: map[string]string{
				envNATSURL:     testNATSURL,
				envMemoryLimit: "512MiB",
			},
			want: "worst-case memory exceeds the budget: 654.8 MiB > 85% of GOMEMLIMIT 512.0 MiB",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			limits := &recordedLimit{}

			code := realMain(&process{
				Args:           []string{commandIngester},
				Lookup:         environment(withIdentity(t, tt.args, rights.IngesterName)),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: limits.setLimit,
				Stderr:         &stderr,
				Hostname:       podHostname,
			})

			difftest.Assert(t, "code", exitConfig, code)
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.want)
			}
			if strings.Contains(stderr.String(), secretMarker) {
				t.Errorf("stderr = %q carries the password", stderr.String())
			}
		})
	}
}

func TestASecondSignalReachesTheSystemThroughTheIngesterWiring(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	otlpAddress := porttest.Free(t)
	ctx, cancel := context.WithTimeout(t.Context(), secondSignalCap)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], commandIngester)
	command.Env = append(os.Environ(),
		reexecFlag+"=1",
		envNATSURL+"="+cluster.URLs()[0],
		envAPIAddr+"="+porttest.Free(t),
		envOTLPAddr+"="+otlpAddress,
	)
	command.Env = append(command.Env, identityEnv(t, rights.IngesterName)...)
	stderr, err := command.StderrPipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	lines := bufio.NewScanner(stderr)
	awaitState(t, lines, rolestack.StateServing)
	silent := otlptest.DialRaw(t, otlpAddress)
	if !otlptest.Answers(t, silent) {
		t.Fatal("the silent OTLP connection was not accepted")
	}
	accepted := time.Now()

	signalChild(t, command)
	awaitState(t, lines, rolestack.StateDraining)
	signalChild(t, command)
	if window := time.Since(accepted); window >= otlp.ConnectionTimeout {
		t.Fatalf("the second SIGTERM came %s after the silent connection was accepted; GracefulStop holds draining "+
			"only for otlp.ConnectionTimeout %s, so the test can no longer prove the second signal", window,
			otlp.ConnectionTimeout)
	}

	if _, err := io.Copy(io.Discard, stderr); err != nil {
		t.Errorf("drain stderr: %v", err)
	}
	waitErr := command.Wait()
	status, _ := command.ProcessState.Sys().(syscall.WaitStatus)
	if !status.Signaled() || status.Signal() != syscall.SIGTERM {
		t.Fatalf("child ended with %v (%v), want killed by the second SIGTERM", command.ProcessState, waitErr)
	}
}

func TestTheRulesHashIsTheCRC32COfTheFileBytes(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Catalog)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read rules: %v", err)
	}
	setup, err := loadIngester(&process{
		Lookup: environment(withIdentity(t, map[string]string{
			envNATSURL:        testNATSURL,
			envRouteRulesFile: path,
		}, rights.IngesterName)),
		Hostname: podHostname,
	}, clock.System{})
	if err != nil {
		t.Fatalf("loadIngester: %v", err)
	}
	without, err := routerules.LoadFile("")
	if err != nil {
		t.Fatalf("loadRules: %v", err)
	}

	got := []uint32{setup.Journal.RulesVersion, without.Hash}

	difftest.Assert(t, "rules versions", []uint32{crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)), 0}, got)
	if setup.Config.RouteRules == nil {
		t.Error("the ingester lost the parsed rules")
	}
}

func TestTheIngesterSetsItsMemoryLimitBeforeItsBudget(t *testing.T) {
	logs := &logtest.Buffer{}
	limits := &recordedLimit{}

	_, err := prepareRole(&process{
		Lookup: environment(withIdentity(t, map[string]string{
			envNATSURL: testNATSURL,
		}, rights.IngesterName)),
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: limits.setLimit,
		Stderr:         logs,
		Hostname:       podHostname,
	}, ingesterRole())
	if err != nil {
		t.Fatalf("prepareRole: %v", err)
	}

	difftest.Assert(t, "GOMEMLIMIT set", []int64{defaultMemoryLimit}, limits.set)
	logged := logs.Event(t, "config.memory_limit")
	want := []any{float64(defaultMemoryLimit), string(membudget.SourceDefault)}
	difftest.Assert(t, "logged limit", want, []any{logged["bytes"], logged["source"]})
}

func TestARoleWhoseStackCannotBeBuiltFailsBeforeItSetsItsMemoryLimit(t *testing.T) {
	limits := &recordedLimit{}
	recipe := ingesterRole()
	recipe.Build = func(*ingesterSetup, *rolestack.Lifecycle, *slog.Logger) (*rolestack.Stack, error) {
		return nil, natsunit.ErrNoWrites
	}

	role, err := prepareRole(&process{
		Lookup: environment(withIdentity(t, map[string]string{
			envNATSURL: testNATSURL,
		}, rights.IngesterName)),
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: limits.setLimit,
		Stderr:         &logtest.Buffer{},
		Hostname:       podHostname,
	}, recipe)

	difftest.Assert(t, "no role, the build error, no limit set", []any{true, true, []int64(nil)}, []any{
		role == nil,
		errors.Is(err, natsunit.ErrNoWrites),
		limits.set,
	})
}

func TestARoleWiredWithoutWritesExitsAsAFailureNotAsAConfigError(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want outcome
	}{
		{
			name: "a stack wired without writes",
			args: withIdentity(t, map[string]string{
				envNATSURL: testNATSURL,
			}, rights.IngesterName),
			want: outcome{
				Code:   exitFailure,
				Stderr: natsunit.ErrNoWrites.Error() + "\n",
			},
		},
		{
			name: "an environment without a NATS identity",
			args: map[string]string{
				envNATSURL: testNATSURL,
			},
			want: outcome{
				Code:   exitConfig,
				Stderr: errNoNATSIdentity.Error() + "\nNATS_INBOX_PREFIX: required\nTOKENS_API_PREFIX: required\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stderr := &logtest.Buffer{}
			recipe := ingesterRole()
			recipe.Build = func(*ingesterSetup, *rolestack.Lifecycle, *slog.Logger) (*rolestack.Stack, error) {
				return nil, natsunit.ErrNoWrites
			}

			code := recipe.run(&process{
				Lookup:         environment(tt.args),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stderr:         stderr,
				Hostname:       podHostname,
			})

			difftest.Assert(t, "exit and stderr", tt.want, outcome{
				Code:   code,
				Stderr: stderr.String(),
			})
		})
	}
}

func TestTheIngesterRefusesRouteRulesItCannotRead(t *testing.T) {
	tests := []struct {
		name  string
		rules string
	}{
		{
			name:  "a rules file that does not parse",
			rules: "this is not a rules file",
		},
		{
			name:  "a rules file that is missing",
			rules: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rules.yaml")
			if tt.rules != "" {
				path = routerulestest.Write(t, tt.rules)
			}

			_, err := loadIngester(&process{
				Lookup: environment(map[string]string{
					envNATSURL:        testNATSURL,
					envRouteRulesFile: path,
				}),
				Hostname: podHostname,
			}, clock.System{})

			if err == nil || !strings.Contains(err.Error(), envRouteRulesFile) {
				t.Errorf("loadIngester error = %v, want one naming %s", err, envRouteRulesFile)
			}
		})
	}
}

func preparedRole[S any](recipe roleRecipe[S]) func(*process) error {
	return func(current *process) error {
		_, err := prepareRole(current, recipe)
		return err
	}
}

func TestEveryRoleLogsAtItsLogLevel(t *testing.T) {
	roles := map[string]func(*process) error{
		commandIngester:  preparedRole(ingesterRole()),
		commandProcessor: preparedRole(processorRole()),
		commandAll:       preparedRole(allRole()),
	}
	type args struct {
		role  string
		level string
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{"the ingester at info", args{commandIngester, "info"}, true},
		{"the ingester at warn", args{commandIngester, "warn"}, false},
		{"the processor at info", args{commandProcessor, "info"}, true},
		{"the processor at warn", args{commandProcessor, "warn"}, false},
		{"all at info", args{commandAll, "info"}, true},
		{"all at warn", args{commandAll, "warn"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			current := processOf(processorEnvironment(t, map[string]string{
				envLogLevel: tt.args.level,
			}))
			current.ReadCgroup = membudgettest.NoCgroup
			current.SetMemoryLimit = (&recordedLimit{}).setLimit
			current.Stderr = &stderr
			if err := roles[tt.args.role](current); err != nil {
				t.Fatalf("prepareRole: %v", err)
			}
			difftest.Assert(t, "config.memory_limit logged", tt.want, strings.Contains(stderr.String(), "config.memory_limit"))
		})
	}
}

func TestEveryRoleSetupTicksOnTheClockItsStartGave(t *testing.T) {
	roleClock := clocktest.NewManual(time.Unix(0, 0))
	ingester, ingesterErr := loadIngester(processOf(processorEnvironment(t, map[string]string{})), roleClock)
	all, allErr := loadAll(processOf(processorEnvironment(t, map[string]string{})), roleClock)
	processor, processorErr := loadProcessor(processOf(processorEnvironment(t, map[string]string{})), roleClock)
	if err := errors.Join(ingesterErr, allErr, processorErr); err != nil {
		t.Fatalf("load: %v", err)
	}
	logger := slog.New(slog.DiscardHandler)
	conn := connConfig(&processor.NATS, rights.ProcessorName, natsunit.PartitionWrites(), processor.Clock, logger)
	stack := newStack(rolestack.NewLifecycle(logger), all.Clock, logger)

	want := rolestack.Clock(roleClock)
	difftest.Assert(t, "the role clock everywhere", []bool{true, true, true, true, true, true, true}, []bool{
		ingester.Clock == want,
		ingester.Journal.Clock == want,
		all.Clock == want,
		all.Journal.Clock == want,
		processor.Clock == want,
		conn.NATS.Clock == want,
		stack.Clock == want,
	})
}
