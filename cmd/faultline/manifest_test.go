package main

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/conf"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/manifesttest"
)

const (
	roleManifest       = "deployment.yaml"
	natsManifest       = "nats.yaml"
	natsConfigFile     = "nats.conf"
	topologyManifest   = "topology.yaml"
	configMapKind      = "ConfigMap"
	natsIncludeLine    = "include accounts/nats-accounts.conf"
	manifestKind       = "Deployment"
	claimKind          = "PersistentVolumeClaim"
	serviceKind        = "Service"
	natsServiceName    = "nats"
	headlessClusterIP  = "None"
	killSlack          = 2 * time.Second
	spoolSlack         = 64 * size.MiB
	spoolImages        = 2
	sleepCommand       = "sleep"
	quantityGi         = "Gi"
	quantityMi         = "Mi"
	natsJetStreamKey   = "jetstream"
	natsFileStoreKey   = "max_file_store"
	natsMaxPayloadKey  = "max_payload"
	natsStoreDirKey    = "store_dir"
	natsSyncKey        = "sync_interval"
	natsSyncShortKey   = "sync"
	natsSyncEveryWrite = "always"
	manifestEnvMissing = "the manifest does not set it"
	sharedScript       = "lib.sh"
	loadRunScript      = "load-run.sh"
	natsConfOpens      = "<<CONF\n"
	natsConfCloses     = "\nCONF\n"
	natsPortHolder     = "${port}"
)

var errUnpricedPreStop = errors.New("preStop is neither a sleep action nor an exec of sleep")

type manifest struct {
	Kind     string            `yaml:"kind"`
	Data     map[string]string `yaml:"data"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Spec manifestPod `yaml:"spec"`
		} `yaml:"template"`
		Resources struct {
			Requests struct {
				Storage string `yaml:"storage"`
			} `yaml:"requests"`
		} `yaml:"resources"`
	} `yaml:"spec"`
}

type manifestService struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		ClusterIP string `yaml:"clusterIP"`
	} `yaml:"spec"`
}

type manifestPod struct {
	TerminationGracePeriodSeconds int `yaml:"terminationGracePeriodSeconds"`
	configMaps                    manifesttest.ConfigMaps
	Containers                    []struct {
		manifesttest.EnvSources `yaml:",inline"`
		Lifecycle               struct {
			PreStop *manifestHandler `yaml:"preStop"`
		} `yaml:"lifecycle"`
		VolumeMounts []struct {
			Name      string `yaml:"name"`
			MountPath string `yaml:"mountPath"`
		} `yaml:"volumeMounts"`
		Resources struct {
			Limits struct {
				Memory string `yaml:"memory"`
			} `yaml:"limits"`
		} `yaml:"resources"`
	} `yaml:"containers"`
	Volumes []struct {
		Name     string `yaml:"name"`
		EmptyDir *struct {
			SizeLimit string `yaml:"sizeLimit"`
		} `yaml:"emptyDir"`
		PersistentVolumeClaim *struct {
			ClaimName string `yaml:"claimName"`
		} `yaml:"persistentVolumeClaim"`
	} `yaml:"volumes"`
}

type manifestHandler struct {
	Sleep *struct {
		Seconds int `yaml:"seconds"`
	} `yaml:"sleep"`
	Exec *struct {
		Command []string `yaml:"command"`
	} `yaml:"exec"`
}

func skeletonFile(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), "deploy", "dev", "skeleton", name)
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return content
}

func skeletonDocuments(t *testing.T, name string) []manifest {
	t.Helper()
	return manifesttest.Decode[manifest](t, name, skeletonFile(t, name))
}

func skeletonPod(t *testing.T, name string) manifestPod {
	t.Helper()
	for _, doc := range skeletonDocuments(t, name) {
		if doc.Kind != manifestKind {
			continue
		}
		if containers := len(doc.Spec.Template.Spec.Containers); containers != 1 {
			t.Fatalf("%s: %s containers = %d, want 1", name, manifestKind, containers)
		}
		pod := doc.Spec.Template.Spec
		pod.configMaps = skeletonConfigMaps(t)
		return pod
	}
	t.Fatalf("no %s in %s", manifestKind, name)
	return manifestPod{}
}

func skeletonClaimBytes(t *testing.T, name, claim string) int64 {
	t.Helper()
	for _, doc := range skeletonDocuments(t, name) {
		if doc.Kind == claimKind && doc.Metadata.Name == claim {
			return quantityBytes(t, doc.Spec.Resources.Requests.Storage)
		}
	}
	t.Fatalf("no %s %q in %s", claimKind, claim, name)
	return 0
}

func (p *manifestPod) requiredEnv(t *testing.T, name string) string {
	t.Helper()
	value, set := p.env()[name]
	if !set {
		t.Fatalf("%s: %s", name, manifestEnvMissing)
	}
	return value
}

func skeletonConfigMaps(t *testing.T) manifesttest.ConfigMaps {
	t.Helper()
	configMaps := manifesttest.ConfigMaps{}
	for _, doc := range skeletonDocuments(t, topologyManifest) {
		if doc.Kind == configMapKind {
			configMaps[doc.Metadata.Name] = doc.Data
		}
	}
	return configMaps
}

func skeletonShared(t *testing.T) map[string]string {
	t.Helper()
	shared := map[string]string{}
	for _, configMap := range skeletonConfigMaps(t) {
		maps.Copy(shared, configMap)
	}
	return shared
}

func (p *manifestPod) env() manifesttest.Env {
	return p.Containers[0].Resolve(p.configMaps)
}

func (p *manifestPod) volumeLimit(t *testing.T, name string) int64 {
	t.Helper()
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.EmptyDir != nil {
			return quantityBytes(t, volume.EmptyDir.SizeLimit)
		}
	}
	t.Fatalf("no emptyDir volume %q", name)
	return 0
}

func (p *manifestPod) claimOf(t *testing.T, name string) string {
	t.Helper()
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.PersistentVolumeClaim != nil {
			return volume.PersistentVolumeClaim.ClaimName
		}
	}
	t.Fatalf("volume %q is not a %s: a new NATS pod would start on an empty store", name, claimKind)
	return ""
}

func (p *manifestPod) mountedAt(t *testing.T, path string) string {
	t.Helper()
	for _, mount := range p.Containers[0].VolumeMounts {
		if mount.MountPath == path {
			return mount.Name
		}
	}
	t.Fatalf("nothing is mounted at %q", path)
	return ""
}

func quantityBytes(t *testing.T, quantity string) int64 {
	t.Helper()
	units := map[string]int64{
		quantityGi: size.GiB,
		quantityMi: size.MiB,
	}
	for suffix, unit := range units {
		number, found := strings.CutSuffix(quantity, suffix)
		if !found {
			continue
		}
		value, err := strconv.ParseInt(number, 10, 64)
		if err != nil {
			t.Fatalf("quantity %q: %v", quantity, err)
		}
		return value * unit
	}
	t.Fatalf("quantity %q has no Gi or Mi suffix", quantity)
	return 0
}

func preStopBudget(handler *manifestHandler) (time.Duration, error) {
	if handler == nil {
		return 0, nil
	}
	if handler.Sleep != nil {
		return time.Duration(handler.Sleep.Seconds) * time.Second, nil
	}
	if handler.Exec == nil {
		return 0, errUnpricedPreStop
	}
	return execSleepBudget(handler.Exec.Command)
}

func execSleepBudget(command []string) (time.Duration, error) {
	index := len(command) - 1
	if index < 1 || command[index-1] != sleepCommand {
		return 0, errUnpricedPreStop
	}
	seconds, err := strconv.Atoi(command[index])
	if err != nil {
		return 0, errors.Join(errUnpricedPreStop, err)
	}
	return time.Duration(seconds) * time.Second, nil
}

func natsSettings(t *testing.T, name, text string) map[string]any {
	t.Helper()
	settings, err := conf.Parse(strings.ReplaceAll(text, natsIncludeLine, ""))
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return settings
}

func natsSetting[T any](t *testing.T, settings map[string]any, path ...string) T {
	t.Helper()
	current := any(settings)
	for _, key := range path {
		section, ok := current.(map[string]any)
		if !ok {
			t.Fatalf("%s: %v is not a section", strings.Join(path, "."), current)
		}
		current = section[key]
	}
	value, ok := current.(T)
	if !ok {
		t.Fatalf("%s = %v, want a %T", strings.Join(path, "."), current, value)
	}
	return value
}

func manifestValues(t *testing.T, pod *manifestPod, overrides manifesttest.Env) manifesttest.Env {
	t.Helper()
	values := pod.env()
	pair := issuedOTLPPair(t)
	standIns := map[string]string{
		envNATSCredsFile:   filetest.Write(t, envNATSCredsFile, nil),
		envNATSTLSCAFile:   filetest.Write(t, envNATSTLSCAFile, nil),
		envOTLPTLSCertFile: pair.CertFile,
		envOTLPTLSKeyFile:  pair.KeyFile,
	}
	for name, path := range standIns {
		if _, declared := values[name]; declared {
			values[name] = path
		}
	}
	maps.Copy(values, overrides)
	return values
}

func manifestAll(t *testing.T, pod *manifestPod, overrides manifesttest.Env) allSetup {
	t.Helper()
	setup, err := loadAll(processOf(manifestValues(t, pod, overrides)), clock.System{})
	if err != nil {
		t.Fatalf("loadAll on the manifest environment: %v", err)
	}
	return setup
}

type roleBuilder func(t *testing.T, values manifesttest.Env) *rolestack.Stack

func builtFrom[S any](role roleRecipe[S]) roleBuilder {
	return func(t *testing.T, values manifesttest.Env) *rolestack.Stack {
		t.Helper()
		setup, err := role.Load(processOf(values), clock.System{})
		if err != nil {
			t.Fatalf("load the role on the manifest environment: %v", err)
		}
		logger := logtest.Logger(&logtest.Buffer{})
		return stackOf(t)(role.Build(&setup, rolestack.NewLifecycle(logger), logger))
	}
}

func TestStopBudgetOfEveryRoleFitsItsGracePeriod(t *testing.T) {
	tests := []struct {
		name     string
		manifest string
		build    roleBuilder
	}{
		{
			name:     commandAll,
			manifest: roleManifest,
			build:    builtFrom(allRole()),
		},
		{
			name:     commandIngester,
			manifest: roleManifest,
			build:    builtFrom(ingesterRole()),
		},
		{
			name:     commandProcessor,
			manifest: roleManifest,
			build:    builtFrom(processorRole()),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := skeletonPod(t, tt.manifest)
			preStop, err := preStopBudget(pod.Containers[0].Lifecycle.PreStop)
			if err != nil {
				t.Fatalf("%s: %v", tt.manifest, err)
			}
			stop := tt.build(t, manifestValues(t, &pod, manifesttest.Env{
				envCheckpointDir:  t.TempDir(),
				envPublishTimeout: journal.MaxPublishTimeout.String(),
			})).WorstStop()
			grace := time.Duration(pod.TerminationGracePeriodSeconds) * time.Second
			t.Logf("%s: worst stop %v of grace %v", tt.name, stop, grace)
			if need := stop + killSlack + preStop; need > grace {
				t.Errorf("%s: stop %v + slack %v + preStop %v = %v > terminationGracePeriodSeconds %v",
					tt.name, stop, killSlack, preStop, need, grace)
			}
		})
	}
}

func TestTheSkeletonNATSHoldsWhatTheAllRoleWrites(t *testing.T) {
	pod := skeletonPod(t, roleManifest)
	nats := skeletonPod(t, natsManifest)
	pod.requiredEnv(t, envNATSURL)
	spoolDir := pod.requiredEnv(t, envCheckpointDir)
	spoolLimit := pod.volumeLimit(t, pod.mountedAt(t, spoolDir))
	setup := manifestAll(t, &pod, manifesttest.Env{
		envCheckpointDir: t.TempDir(),
	})
	settings := skeletonNATSSettings(t)
	fileStore := natsSetting[int64](t, settings, natsJetStreamKey, natsFileStoreKey)
	storeDir := natsSetting[string](t, settings, natsJetStreamKey, natsStoreDirKey)
	streams := setup.Partition.Streams
	worst := setup.Partition.Limits.WorstCheckpointBytes()
	bucket := setup.Partition.Checkpoint(0).MaxBytes
	tests := []struct {
		name string
		need int64
		have int64
	}{
		{
			name: "partition streams, checkpoint buckets and the dead letter stream fit max_file_store",
			need: int64(streams.Partitions)*(streams.MaxBytesPerPartition+bucket) + natsjs.DeadLetterMaxBytes,
			have: fileStore,
		},
		{
			name: "max_file_store fits the claim mounted at store_dir",
			need: fileStore,
			have: skeletonClaimBytes(t, natsManifest, nats.claimOf(t, nats.mountedAt(t, storeDir))),
		},
		{
			name: "max_payload carries the largest record with its headers",
			need: natsjs.PayloadNeed(),
			have: natsSetting[int64](t, settings, natsMaxPayloadKey),
		},
		{
			name: "the spool volume holds two worst images and slack",
			need: spoolImages*worst + spoolSlack,
			have: spoolLimit,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.need > tt.have {
				t.Errorf("need %d B (%.1f MiB) > have %d B (%.1f MiB)",
					tt.need, float64(tt.need)/size.MiB, tt.have, float64(tt.have)/size.MiB)
			}
		})
	}
}

func TestEveryDevVolumeTakesASecondProvision(t *testing.T) {
	tests := []struct {
		name   string
		args   func(t *testing.T) map[string]any
		shared func(t *testing.T) map[string]string
	}{
		{
			name: "devnats and the load run with the default sizes",
			args: localNATSSettings,
			shared: func(*testing.T) map[string]string {
				return nil
			},
		},
		{
			name:   "the skeleton with its own sizes",
			args:   skeletonNATSSettings,
			shared: skeletonShared,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fileStore := natsSetting[int64](t, tt.args(t), natsJetStreamKey, natsFileStoreKey)
			cluster := startNATS(t, singleNATSNode, func(options *server.Options) {
				options.JetStreamMaxStore = fileStore
			})
			values := processorEnvironment(t, lo.Assign(tt.shared(t), map[string]string{
				envNATSURL:       cluster.URLs()[0],
				envCheckpointDir: t.TempDir(),
			}))

			provisioned(t, values)
			provisioned(t, values)
		})
	}
}

func TestEveryShippedNATSConfirmsARecordOnlyOnceItIsOnTheDisk(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) map[string]any
	}{
		{
			name: "devnats and the load run",
			args: localNATSSettings,
		},
		{
			name: "the skeleton",
			args: skeletonNATSSettings,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := map[string]any{
				natsSyncKey: natsSyncEveryWrite,
			}
			got := natsFlushSettings(t, tt.args(t))
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("flush settings of %s (-want +got):\n%s", natsJetStreamKey, diff)
			}
		})
	}
}

func natsFlushSettings(t *testing.T, settings map[string]any) map[string]any {
	t.Helper()
	section := maps.Clone(natsSetting[map[string]any](t, settings, natsJetStreamKey))
	maps.DeleteFunc(section, func(key string, _ any) bool {
		return !strings.EqualFold(key, natsSyncKey) && !strings.EqualFold(key, natsSyncShortKey)
	})
	return section
}

func skeletonNATSSettings(t *testing.T) map[string]any {
	t.Helper()
	return natsSettings(t, natsConfigFile, string(skeletonFile(t, natsConfigFile)))
}

func localNATSSettings(t *testing.T) map[string]any {
	t.Helper()
	_, opened, found := strings.Cut(hackScript(t, sharedScript), natsConfOpens)
	text, _, closed := strings.Cut(opened, natsConfCloses)
	if !found || !closed {
		t.Fatalf("no nats-server conf in %s", sharedScript)
	}
	return natsSettings(t, sharedScript, strings.ReplaceAll(text, natsPortHolder, strconv.Itoa(server.DEFAULT_PORT)))
}

func hackScript(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), "hack", name)
	script, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(script)
}

func TestTheLoadRunGivesEachProcessTheLimitsOfItsDeployment(t *testing.T) {
	program, nats := skeletonPod(t, roleManifest), skeletonPod(t, natsManifest)
	want := []string{
		"program_memory=" + systemdSize(&program),
		"program_heap=" + program.requiredEnv(t, envMemoryLimit),
		"nats_memory=" + systemdSize(&nats),
		"nats_heap=" + nats.requiredEnv(t, envMemoryLimit),
		"stop_seconds=" + strconv.Itoa(program.TerminationGracePeriodSeconds),
	}
	lines := strings.Split(hackScript(t, loadRunScript), "\n")
	for _, limit := range want {
		if !slices.Contains(lines, limit) {
			t.Errorf("%s has no line %q, the value of the deployment", loadRunScript, limit)
		}
	}
}

func systemdSize(pod *manifestPod) string {
	return strings.TrimSuffix(pod.Containers[0].Resources.Limits.Memory, "i")
}

func TestTheSkeletonNATSServiceIsHeadless(t *testing.T) {
	clusterIPs := map[string]string{}
	for _, doc := range manifesttest.Decode[manifestService](t, natsManifest, skeletonFile(t, natsManifest)) {
		if doc.Kind == serviceKind {
			clusterIPs[doc.Metadata.Name] = doc.Spec.ClusterIP
		}
	}
	want := map[string]string{
		natsServiceName: headlessClusterIP,
	}
	if diff := cmp.Diff(want, clusterIPs); diff != "" {
		t.Errorf("%s services by clusterIP (-want +got):\n%s", natsManifest, diff)
	}
}

func TestTheSkeletonNATSGoHeapLimitStaysBelowItsContainerLimit(t *testing.T) {
	nats := skeletonPod(t, natsManifest)
	raw, set := nats.env()[envMemoryLimit]
	if !set {
		t.Fatalf("%s: %s", envMemoryLimit, manifestEnvMissing)
	}
	heap, err := membudget.Enforce(membudget.Process{
		Requested:  requestedMemoryLimit(environment(nats.env())),
		ReadCgroup: membudgettest.NoCgroup,
		SetMemoryLimit: func(limit int64) int64 {
			return limit
		},
	}, memoryPolicy(), nil)
	if err != nil {
		t.Fatalf("%s=%q: %v", envMemoryLimit, raw, err)
	}
	container := quantityBytes(t, nats.Containers[0].Resources.Limits.Memory)
	if heap.Bytes >= container {
		t.Errorf("%s %s >= limits.memory %s: the nats-server heap leaves no room for its stacks and buffers",
			envMemoryLimit, raw, nats.Containers[0].Resources.Limits.Memory)
	}
}
