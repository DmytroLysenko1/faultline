package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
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
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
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

	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), porttest.Network, otlpAddress)

	if err == nil {
		natsjstest.CloseQuietly(t, conn)
		t.Fatal("the OTLP port accepted a connection before the ingester serves")
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("dial OTLP before serving = %v, want refused", err)
	}
	difftest.Assert(t, "health and readiness while waiting", []int{http.StatusOK, http.StatusServiceUnavailable}, []int{
		statusOf(t, api, healthPath),
		statusOf(t, api, readyPath),
	})
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", natsunit.StageAwaitStreams, logs.Event(t, rolestack.EventStartCanceled)["stage"])
}

const ingesterBreakdown = "otlp requests 440.0 MiB, otlp connections 145.0 MiB, records before pubAck 60.0 MiB, " +
	"nats connections 8.5 MiB, token directory 0.8 MiB, admission tokens 0.4 MiB"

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
	difftest.Assert(t, "breakdown", ingesterBreakdown, membudget.Breakdown(parts))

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
			want: "NATS_URL: url 1 carries credentials, keep them out of the url and set NATS_CREDS_FILE",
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
			want: "worst-case memory exceeds the budget: 654.8 MiB > 85% of GOMEMLIMIT 512.0 MiB (" + ingesterBreakdown + ")",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRefusedWithTheLine(t, commandIngester, withIdentity(t, tt.args, rights.IngesterName), tt.want)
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

	signalChild(t, command)
	awaitState(t, lines, rolestack.StateDraining)
	signalChild(t, command)

	if _, err := io.Copy(io.Discard, stderr); err != nil {
		t.Errorf("drain stderr: %v", err)
	}
	waitErr := command.Wait()
	status, _ := command.ProcessState.Sys().(syscall.WaitStatus)
	if !status.Signaled() || status.Signal() != syscall.SIGTERM {
		t.Fatalf("child ended with %v (%v), want killed by the second SIGTERM", command.ProcessState, waitErr)
	}
}

func TestTheIngesterJournalsTheRulesHash(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Catalog)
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
	rules, err := routerules.LoadFile(path)
	if err != nil {
		t.Fatalf("load rules: %v", err)
	}

	difftest.Assert(t, "rules version", rules.Hash, setup.Journal.RulesVersion)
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
	logged := logs.Event(t, rolestack.EventMemoryLimit)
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
				Code: exitConfig,
				Stderr: noNATSIdentity + "\nNATS_INBOX_PREFIX: required\nTOKENS_API_PREFIX: required\n" +
					natsunit.ErrNoWrites.Error() + "\n",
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
				Notify:         signaltest.AlreadySignalled,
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
		want  func(path string) string
	}{
		{
			name:  "a rules file that does not parse",
			rules: "this is not a rules file",
			want: func(path string) string {
				return "ROUTE_RULES_FILE: " + path + ": invalid route rules: yaml: unmarshal errors: " +
					"line 1: cannot unmarshal !!str `this is...` into routerules.document"
			},
		},
		{
			name:  "a rules file that is missing",
			rules: "",
			want: func(path string) string {
				return "ROUTE_RULES_FILE: " + path + ": stat " + path + ": no such file or directory"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rules.yaml")
			if tt.rules != "" {
				path = routerulestest.Write(t, tt.rules)
			}
			values := withIdentity(t, map[string]string{
				envNATSURL:        testNATSURL,
				envRouteRulesFile: path,
			}, rights.IngesterName)
			assertRefusedWithTheLine(t, commandIngester, values, tt.want(path))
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
			logged := strings.Contains(stderr.String(), rolestack.EventMemoryLimit)
			difftest.Assert(t, "config.memory_limit logged", tt.want, logged)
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
		conn.Clock == want,
		stack.Clock == want,
	})
}

func TestARoleBuildFailureExitsByItsOwnersMark(t *testing.T) {
	journalWithoutClock := func() error {
		options := testJournalOptions()
		options.Clock = nil
		_, _, err := natsunit.JournalLayer(nil, &natsunit.JournalConfig{
			Options: *options,
		}, nil)
		return err
	}
	tests := []struct {
		name string
		args func() error
		want refusalOutcome
	}{
		{
			name: "a journal built without a clock",
			args: journalWithoutClock,
			want: refusalOutcome{
				Code:    exitFailure,
				Refusal: "invalid journal options: no clock\n",
			},
		},
		{
			name: "a field error its owner refused",
			args: func() error {
				return &fielderr.Error{
					Field: partition.FieldIdleAfter,
					Err:   fielderr.ErrRequired,
				}
			},
			want: refusalOutcome{
				Code:    exitConfig,
				Refusal: "IDLE_ADVANCE_AFTER: required\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			recipe := roleRecipe[struct{}]{
				Load: func(*process, rolestack.Clock) (struct{}, error) {
					return struct{}{}, nil
				},
				Level: func(*struct{}) slog.Level {
					return slog.LevelInfo
				},
				Build: func(*struct{}, *rolestack.Lifecycle, *slog.Logger) (*rolestack.Stack, error) {
					return nil, tt.args()
				},
			}
			code := recipe.run(&process{
				Stderr: &stderr,
			})
			difftest.Assert(t, "refusal", tt.want, refusalOutcome{
				Code:    code,
				Refusal: stderr.String(),
			})
		})
	}
}
