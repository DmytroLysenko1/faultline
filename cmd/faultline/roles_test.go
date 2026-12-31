package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition/partitiontest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	ingesterTightLimit = 512 * size.MiB
	stuckRequestSpans  = 6000
	stuckServiceParts  = 3
	eventDisconnected  = "nats.disconnected"
)

func ingesterOn(t *testing.T, urls []string) *ingesterSetup {
	t.Helper()
	rules, err := routerules.LoadFile("")
	if err != nil {
		t.Fatalf("rules: %v", err)
	}
	return &ingesterSetup{
		Config: Config{
			APIAddr:      porttest.LoopbackAddress(),
			OTLPAddr:     porttest.LoopbackAddress(),
			OTLPHTTPAddr: porttest.LoopbackAddress(),
			RouteRules:   rules.Rules,
		},
		Ingest:  testIngest(),
		NATS:    *natsSetup(t, rights.IngesterName, urls...),
		Journal: *testJournalOptions(),
		Clock:   clock.System{},
	}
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
	setup := ingesterOn(t, cluster.URLs())
	notify, done, life := serveIngester(t, setup, logs)
	waittest.Eventually(t, "serving", life.Served)

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	stopped := logtest.Values(logs.All(t, rolestack.EventLayerStopped), "layer")
	difftest.Assert(t, "stop order", []any{"tails", "otlp", "journal", "directory", "stats", "conn", "http", "tracing"}, stopped)
	want := []string{"starting", "connecting", "serving", "draining", rolestacktest.TimelineFinalStats, "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, logs))
	final := logs.All(t, rolestack.EventPipelineStats)
	if _, found := final[len(final)-1]["ingest"]; !found {
		t.Errorf("the final pipeline.stats has no ingest group: %v", final[len(final)-1])
	}
}

func TestTheOTLPPortOpensOnlyWithServing(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, cluster.URLs())
	notify, done, _ := serveIngester(t, setup, logs)
	waittest.Eventually(
		t,
		"waiting for the streams",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingStreams)),
	)

	api := apiAddressOf(t, logs)
	difftest.Assert(t, "listening components while waiting", []any{"api"},
		logtest.Values(logs.All(t, rolestack.EventListening), "component"))
	difftest.Assert(t, "health and readiness while waiting", []int{http.StatusOK, http.StatusServiceUnavailable}, []int{
		statusOf(t, api, connectapi.HealthPath),
		statusOf(t, api, connectapi.ReadyPath),
	})
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", natsunit.StageAwaitStreams, logs.Event(t, rolestack.EventStartCanceled)["stage"])
}

func ingesterContributions(t *testing.T, extra map[string]string) []membudget.Contribution {
	t.Helper()
	values := map[string]string{
		envNATSURL: testNATSURL,
	}
	maps.Copy(values, extra)
	setup, err := loadIngester(processOf(withIdentity(t, values, rights.IngesterName)), clock.System{})
	if err != nil {
		t.Fatalf("loadIngester: %v", err)
	}
	logger := logtest.Logger(&logtest.Buffer{})
	return stackOf(t)(ingesterStack(&setup, rolestack.NewLifecycle(logger), logger)).Contributions()
}

func TestTheIngesterFitsItsMemoryBudgetAtDefaults(t *testing.T) {
	if err := membudget.Check(ingesterContributions(t, nil), defaultMemoryLimit); err != nil {
		t.Errorf("the ingester does not fit the default GOMEMLIMIT: %v", err)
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
			name: "a memory limit below the ingester's worst case",
			args: map[string]string{
				envNATSURL:     testNATSURL,
				envMemoryLimit: "512MiB",
			},
			want: budgetRefusal(t, ingesterContributions(t, nil), ingesterTightLimit),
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
	ctx, cancel := context.WithTimeout(t.Context(), secondSignalCap)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], commandIngester)
	command.Env = append(os.Environ(),
		reexecFlag+"=1",
		envNATSURL+"="+cluster.URLs()[0],
		envAPIAddr+"="+porttest.Loopback,
		envOTLPAddr+"="+porttest.Loopback,
		envOTLPHTTPAddr+"="+porttest.Loopback,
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
	serving := awaitState(t, lines, rolestack.StateServing)
	silent := porttest.Dial(t, otlpAddressOf(t, serving))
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
		return nil, natsunit.ErrFollowMismatch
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
		errors.Is(err, natsunit.ErrFollowMismatch),
		limits.set,
	})
}

func TestARoleWiredWronglyExitsByItsOwnersMark(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want outcome
	}{
		{
			name: "a stack wired with the wrong follower",
			args: withIdentity(t, map[string]string{
				envNATSURL: testNATSURL,
			}, rights.IngesterName),
			want: outcome{
				Code:   exitFailure,
				Stderr: natsunit.ErrFollowMismatch.Error() + "\n",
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
					natsunit.ErrFollowMismatch.Error() + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stderr := &logtest.Buffer{}
			recipe := ingesterRole()
			recipe.Build = func(*ingesterSetup, *rolestack.Lifecycle, *slog.Logger) (*rolestack.Stack, error) {
				return nil, natsunit.ErrFollowMismatch
			}

			code := recipe.run(&process{
				Lookup:         environment(tt.args),
				ReadBuild:      noBuildRecord,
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

func TestTheIngesterNamesTheRouteRulesFileItCannotRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	values := withIdentity(t, map[string]string{
		envNATSURL:        testNATSURL,
		envRouteRulesFile: path,
	}, rights.IngesterName)

	assertRefusedWithTheLine(t, commandIngester, values, "ROUTE_RULES_FILE: "+filerefusal.Check(path).Error())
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
	conn := connConfig(&processor.NATS, rights.ProcessorName, processor.Clock, logger)
	stack := newStack(rolestack.NewLifecycle(logger), all.Clock, logger)

	want := timeSource(roleClock)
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
				Load: func(*process, timeSource) (struct{}, error) {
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

func builtRoles(t *testing.T, extra map[string]string, urls ...string) map[string]*partitiontest.Run {
	t.Helper()
	processOn := func(user string) *process {
		values := allEnvironment(t, urls)
		maps.Copy(values, extra)
		return processOf(withIdentity(t, values, user))
	}
	builds := map[string]func(*rolestack.Lifecycle, *slog.Logger) (*rolestack.Stack, error){
		rights.IngesterName: func(life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
			setup, err := loadIngester(processOn(rights.IngesterName), clock.System{})
			if err != nil {
				t.Fatalf("loadIngester: %v", err)
			}
			return ingesterStack(&setup, life, logger)
		},
		rights.ProcessorName: func(life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
			setup, err := loadProcessor(processOn(rights.ProcessorName), clock.System{})
			if err != nil {
				t.Fatalf("loadProcessor: %v", err)
			}
			return processorStack(&setup, life, logger)
		},
		rights.AllName: func(life *rolestack.Lifecycle, logger *slog.Logger) (*rolestack.Stack, error) {
			setup, err := loadAll(processOn(rights.ProcessorName), clock.System{})
			if err != nil {
				t.Fatalf("loadAll: %v", err)
			}
			return allStack(&setup, life, logger)
		},
	}
	runs := map[string]*partitiontest.Run{}
	for name, build := range builds {
		run := partitiontest.NewRun()
		run.Stack = stackOf(t)(build(run.Life, logtest.Logger(run.Logs)))
		runs[name] = run
	}
	return runs
}

func alertsOf(role *rolestack.Stack) []string {
	var rules []selfalert.Rule
	for index := range role.Layers {
		rules = append(rules, role.Layers[index].Alerts...)
	}
	var events []string
	for _, alert := range selfalert.NewEvaluator(rules).Alerts() {
		events = append(events, alert.Event)
	}
	return events
}

func TestEveryRolePrintsExactlyItsAlerts(t *testing.T) {
	writes := []string{
		"nats.write_not_denied",
		"nats.write_probe_stale",
	}
	directory := []string{
		"auth.token_directory_stale",
		"auth.token_sequence_regressed",
		"auth.token_revoke_blocked",
		"auth.token_bucket_drift",
		"auth.token_epoch_changed",
		"auth.token_mass_revoke",
	}
	partitions := []string{
		"windows.clock_skew_ratio_high",
		"windows.late_drop_ratio_high",
		"windows.watermark_lag_high",
		"windows.cardinality_limit_reached",
		"windows.series_limit_reached",
		"windows.sketch_budget_exhausted",
		"pairing.saturated",
		"pairing.tombstones_evicting",
		"graph.limit_reached",
		"feed.lag_high",
		"journal.sequence_gap",
		"journal.poison_records",
		"journal.heartbeat_conflict_unread",
		"checkpoint.stale",
	}
	reads := []string{
		"nats.state_unread",
	}
	streams := []string{
		"journal.stream_near_full",
	}
	want := map[string][]string{
		rights.IngesterName:  slices.Concat(writes, directory, reads, streams),
		rights.ProcessorName: slices.Concat(writes, partitions, reads),
		rights.AllName:       slices.Concat(writes, directory, partitions, reads, streams),
	}
	got := map[string][]string{}
	for name, run := range builtRoles(t, nil, testNATSURL) {
		got[name] = alertsOf(run.Stack)
	}

	difftest.Assert(t, "alerts by role", want, got)
}

func printedKeys(t *testing.T, logs *logtest.Buffer) []string {
	t.Helper()
	lines := slices.DeleteFunc(strings.Split(logs.String(), "\n"), func(line string) bool {
		return !strings.Contains(line, `"`+rolestack.EventPipelineStats+`"`)
	})
	if len(lines) == 0 {
		t.Fatalf("no report among the lines:\n%s", logs.String())
	}
	decoder := jsontext.NewDecoder(strings.NewReader(lines[len(lines)-1]), jsontext.AllowDuplicateNames(true))
	if _, err := decoder.ReadToken(); err != nil {
		t.Fatalf("open the report: %v", err)
	}
	var keys []string
	for decoder.PeekKind() != jsontext.KindEndObject {
		name, err := decoder.ReadToken()
		if err != nil {
			t.Fatalf("read a key of the report: %v", err)
		}
		keys = append(keys, name.String())
		if err := decoder.SkipValue(); err != nil {
			t.Fatalf("skip the value of %s: %v", name, err)
		}
	}
	return keys
}

func TestNoTwoLayersPrintOneGroup(t *testing.T) {
	cluster := provisionedNATS(t)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	head := []string{"time", "level", "msg", "final"}
	served := []string{"api"}
	intake := []string{
		"journal", "auth", "ingest", "failures", "admission", "connections", "otlp_http", "http_connections",
	}
	partitions := []string{
		"feed", "checkpoint", "lease", "revision", "nodes", "edges", "pairing", "graph", "windows", "cardinality", "sketch", "pipeline",
	}
	want := map[string][]string{
		rights.IngesterName:  slices.Concat(head, intake, []string{"stream", "alerts"}),
		rights.ProcessorName: slices.Concat(head, served, partitions, []string{"alerts"}),
		rights.AllName:       slices.Concat(head, served, intake, partitions, []string{"stream", "alerts"}),
	}
	got := map[string][]string{}
	roles := builtRoles(t, nil, cluster.URLs()...)
	for _, name := range slices.Sorted(maps.Keys(roles)) {
		run := roles[name]
		run.Launch(t, run.Stack)
		waittest.EventuallyLogged(t, name+" serving", run.Life.Served, run.Logs)
		run.StopCleanly(t)
		got[name] = printedKeys(t, run.Logs)
	}

	difftest.Assert(t, "keys of the final report by role", want, got)
}

func reportQuickly(t *testing.T, role *rolestack.Stack) {
	t.Helper()
	role.StatsInterval = quickStatsInterval
	*layerNamed(t, role, layerStats) = role.StatsLayer()
}

func TestEveryRoleProvesItsAlertsFromItsLiveSources(t *testing.T) {
	cluster := provisionedNATS(t)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	everyRole := []string{selfalert.NATSWriteNotDenied, selfalert.NATSWriteProbeStale, selfalert.NATSStateUnread}
	writers := []string{selfalert.StreamNearFull}
	followers := []string{selfalert.FeedLagHigh, selfalert.CheckpointStale}
	judged := map[string][]string{
		rights.IngesterName:  slices.Concat(everyRole, writers),
		rights.ProcessorName: slices.Concat(everyRole, followers),
		rights.AllName:       slices.Concat(everyRole, writers, followers),
	}
	roles := builtRoles(t, nil, cluster.URLs()...)
	for _, name := range slices.Sorted(maps.Keys(roles)) {
		run := roles[name]
		reportQuickly(t, run.Stack)
		run.Launch(t, run.Stack)
		waittest.EventuallyLogged(t, name+" proves every alert of its sources", func() bool {
			return allOK(lastAlertStates(t, run.Logs), judged[name])
		}, run.Logs)
		run.StopCleanly(t)
	}
}

func allOK(states map[string]any, events []string) bool {
	return !slices.ContainsFunc(events, func(event string) bool {
		return states[event] != alertOK
	})
}

func TestOldCredentialsKeepServing(t *testing.T) {
	cluster := natsjstest.Start(t, singleNATSNode, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: rightsPinnedAtIssue,
	}))
	values := lo.Assign(skeletonShared(t), allEnvironment(t, cluster.URLs()))
	provisioned(t, values)
	exportOneCall(t, values)

	serveEveryRole(t, values)
	provisioned(t, values)
	serveEveryRole(t, values)

	restarted := startAll(t, withIdentity(t, values, rights.AllName))
	graphs := graphsOf(t, restarted.logs)
	waittest.Eventually(t, "the call exported before the second provision", func() bool {
		return calls(t, graphs) == 1
	})
	restarted.sig.Send()
	rolestacktest.AssertCode(t, <-restarted.done, rolestack.ExitOK, restarted.logs)
}

func exportOneCall(t *testing.T, values map[string]string) {
	t.Helper()
	ingester := startRole(t, commandIngester, withIdentity(t, values, rights.IngesterName))
	ingester.serving(t)
	exporter := ptraceotlp.NewGRPCClient(otlptest.Dial(t, otlpAddressOf(t, ingester.logs)))
	if _, err := exporter.Export(t.Context(), callRequest(1)); err != nil {
		t.Fatalf("Export: %v", err)
	}
	ingester.stop(t)
}

func serveEveryRole(t *testing.T, values map[string]string) {
	t.Helper()
	for _, role := range []string{commandIngester, commandProcessor, commandAll} {
		life := startRole(t, role, withIdentity(t, values, role))
		life.serving(t)
		life.stop(t)
	}
}

func TestAnIngesterStopsCleanlyAfterNATSStoppedReading(t *testing.T) {
	world := newKillWorld(t, true)
	ingester := startRole(t, commandIngester, world.ingesterValues(t))
	ingester.serving(t)
	exporter := ptraceotlp.NewGRPCClient(otlptest.Dial(t, otlpAddressOf(t, ingester.logs)))
	answers := exportUntilExited(t, ingester, exporter)
	world.proxy.StallFirstOn(world.topology(t).Subject(0))
	ingester.reach(t, "a write the stalled NATS cut", func() bool {
		return len(ingester.logs.All(t, eventDisconnected)) > 0
	})

	ingester.stop(t)

	answers.assertAcceptedAreStored(t, world)
}

func TestAnIngesterStopsWhileItsCutLinkIsComingBack(t *testing.T) {
	world := newKillWorld(t, true)
	ingester := startRole(t, commandIngester, lo.Assign(world.ingesterValues(t), map[string]string{
		envNATSConnectTimeout: time.Minute.String(),
	}))
	ingester.serving(t)
	exporter := ptraceotlp.NewGRPCClient(otlptest.Dial(t, otlpAddressOf(t, ingester.logs)))
	answers := exportUntilExited(t, ingester, exporter)
	ungreeted := world.proxy.GreetNobodyFromNow()
	world.proxy.StallFirstOn(world.topology(t).Subject(0))
	ingester.reach(t, "a dial NATS accepts and never greets", func() bool {
		return ungreeted.Load() > 0
	})

	code := ingester.terminate(t)

	difftest.Assert(t, "code", exitFailure, code)
	failed, _ := ingester.logs.Event(t, "lifecycle.stop_failed")["layers"].([]any)
	if !slices.Contains(failed, any("otlp")) || !slices.Contains(failed, any("journal")) {
		t.Errorf("layers that did not finish = %v, want otlp and journal among them", failed)
	}
	answers.assertAcceptedAreStored(t, world)
}

type exportAnswers struct {
	exporters sync.WaitGroup
	lock      sync.Mutex
	acked     []string
	failed    int
}

func (a *exportAnswers) add(mark string, response ptraceotlp.ExportResponse, err error) {
	a.lock.Lock()
	defer a.lock.Unlock()
	if err != nil || response.PartialSuccess().RejectedSpans() > 0 {
		a.failed++
		return
	}
	a.acked = append(a.acked, mark)
}

func (a *exportAnswers) accepted() int {
	a.lock.Lock()
	defer a.lock.Unlock()
	return len(a.acked)
}

func (a *exportAnswers) assertAcceptedAreStored(t *testing.T, world *killWorld) {
	t.Helper()
	a.exporters.Wait()
	if a.failed == 0 {
		t.Error("no export was answered as failed, want the ones that lost their connection")
	}
	stored := map[string]bool{}
	for _, found := range streamSpans(t, world.cluster.URLs()[0], world.topology(t)) {
		stored[found.Service.Name] = true
	}
	lost := slices.DeleteFunc(slices.Clone(a.acked), func(mark string) bool {
		return stored[mark]
	})
	if len(lost) > 0 {
		t.Errorf("%d of %d accepted exports are not in the stream: %v", len(lost), len(a.acked), lost)
	}
}

func exportUntilExited(t *testing.T, ingester *processorLife, exporter ptraceotlp.GRPCClient) *exportAnswers {
	t.Helper()
	answers := &exportAnswers{}
	t.Cleanup(answers.exporters.Wait)
	for range killExporters {
		request, marked := incompressibleRequest()
		answers.exporters.Go(func() {
			for ingester.running() {
				mark := rand.Text()
				marked.Attributes().PutStr(attrServiceName, mark)
				response, err := exporter.Export(t.Context(), request)
				answers.add(mark, response, err)
			}
		})
	}
	ingester.reach(t, "accepted exports", func() bool {
		return answers.accepted() >= killExporters
	})
	return answers
}

func incompressibleRequest() (ptraceotlp.ExportRequest, pcommon.Resource) {
	traces := ptrace.NewTraces()
	for trace := range uint32(stuckRequestSpans) {
		var service strings.Builder
		for range stuckServiceParts {
			service.WriteString(rand.Text())
		}
		appendSpan(traces, service.String(), ptrace.SpanKindServer, trace, calleeSpan, 0)
	}
	marked := traces.ResourceSpans().At(0).Resource()
	return ptraceotlp.NewExportRequestFromTraces(traces), marked
}
