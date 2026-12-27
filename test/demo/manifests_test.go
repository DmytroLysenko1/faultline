package demo_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/conf"
	"github.com/nats-io/nats-server/v2/server"
	"go.yaml.in/yaml/v3"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/manifesttest"
)

const (
	kubectlBinary   = "kubectl"
	deploymentKind  = "Deployment"
	selfTracingEnv  = "SELF_TRACING_ENDPOINT"
	memoryLimitEnv  = "GOMEMLIMIT"
	serviceKind     = "Service"
	claimKind       = "PersistentVolumeClaim"
	natsStoreClaim  = "nats-store"
	roleName        = "faultline"
	natsName        = "nats"
	nameLabel       = "app.kubernetes.io/name"
	partOfLabel     = "app.kubernetes.io/part-of"
	natsConfigPath  = "nats.conf"
	natsReadiness   = "/healthz?js-enabled-only=true"
	natsStoreVolume = "store"
	natsMonitorPort = 8222
	natsImagePin    = "NATS_IMAGE="
	configMapKind   = "ConfigMap"
	topologyName    = "faultline-topology"
	credsMount      = "/creds"
	otlpTLSMount    = "/otlp-tls"
	accountsMount   = "/etc/nats/accounts"
	includeLine     = "include accounts/nats-accounts.conf"
	provisionJob    = "deploy/dev/provision-job.yaml"
	ownerReadOnly   = 0o400
)

type document struct {
	Kind     string            `yaml:"kind"`
	Data     map[string]string `yaml:"data"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Selector    selector      `yaml:"selector"`
		Ports       []servicePort `yaml:"ports"`
		Replicas    int           `yaml:"replicas"`
		AccessModes []string      `yaml:"accessModes"`
		Resources   struct {
			Requests struct {
				Storage string `yaml:"storage"`
			} `yaml:"requests"`
		} `yaml:"resources"`
		Strategy struct {
			Type string `yaml:"type"`
		} `yaml:"strategy"`
		Template struct {
			Metadata struct {
				Labels labelSet `yaml:"labels"`
			} `yaml:"metadata"`
			Spec podSpec `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

type servicePort struct {
	Port       int    `yaml:"port"`
	TargetPort string `yaml:"targetPort"`
}

type podSpec struct {
	AutomountServiceAccountToken  *bool      `yaml:"automountServiceAccountToken"`
	TerminationGracePeriodSeconds int        `yaml:"terminationGracePeriodSeconds"`
	SecurityContext               podContext `yaml:"securityContext"`
	Containers                    []struct {
		manifesttest.EnvSources `yaml:",inline"`
		Image                   string   `yaml:"image"`
		ImagePullPolicy         string   `yaml:"imagePullPolicy"`
		Command                 []string `yaml:"command"`
		ReadinessProbe          probe    `yaml:"readinessProbe"`
		LivenessProbe           probe    `yaml:"livenessProbe"`
		Ports                   []struct {
			Name          string `yaml:"name"`
			ContainerPort int    `yaml:"containerPort"`
		} `yaml:"ports"`
		VolumeMounts []struct {
			Name      string `yaml:"name"`
			MountPath string `yaml:"mountPath"`
			ReadOnly  bool   `yaml:"readOnly"`
		} `yaml:"volumeMounts"`
		Resources struct {
			Limits struct {
				Memory string `yaml:"memory"`
			} `yaml:"limits"`
		} `yaml:"resources"`
		SecurityContext containerContext `yaml:"securityContext"`
	} `yaml:"containers"`
	Volumes []struct {
		Name     string `yaml:"name"`
		EmptyDir *struct {
			Medium    string `yaml:"medium"`
			SizeLimit string `yaml:"sizeLimit"`
		} `yaml:"emptyDir"`
		PersistentVolumeClaim *struct {
			ClaimName string `yaml:"claimName"`
		} `yaml:"persistentVolumeClaim"`
		Secret *struct {
			SecretName  string `yaml:"secretName"`
			DefaultMode int    `yaml:"defaultMode"`
		} `yaml:"secret"`
	} `yaml:"volumes"`
}

type probe struct {
	HTTPGet struct {
		Path   string `yaml:"path"`
		Port   string `yaml:"port"`
		Scheme string `yaml:"scheme"`
	} `yaml:"httpGet"`
}

type disk struct {
	Mounted   bool
	OnDisk    bool
	SizeLimit bool
}

type podContext struct {
	RunAsNonRoot   bool `yaml:"runAsNonRoot"`
	RunAsUser      int  `yaml:"runAsUser"`
	RunAsGroup     int  `yaml:"runAsGroup"`
	FSGroup        int  `yaml:"fsGroup"`
	SeccompProfile struct {
		Type string `yaml:"type"`
	} `yaml:"seccompProfile"`
}

type containerContext struct {
	AllowPrivilegeEscalation *bool `yaml:"allowPrivilegeEscalation"`
	ReadOnlyRootFilesystem   bool  `yaml:"readOnlyRootFilesystem"`
	Capabilities             struct {
		Drop []string `yaml:"drop"`
	} `yaml:"capabilities"`
}

type hardening struct {
	NoServiceAccountToken bool
	PullsLocalImageOnly   bool
	ReadyOn               string
	LiveOn                string
	Pod                   podContext
	Container             containerContext
	MemoryLimit           string
	Env                   manifesttest.Env
	Spool                 disk
}

type rollout struct {
	Replicas int
	Strategy string
}

type claim struct {
	AccessModes []string
	Storage     string
}

type labelSet map[string]any

type selector struct {
	MatchLabels labelSet `yaml:"matchLabels"`
	Labels      labelSet `yaml:",inline"`
}

type podsByService map[string][]string

type skeleton struct {
	ConfigMaps  manifesttest.ConfigMaps
	Deployments map[string]document
	Selectors   map[string]labelSet
	Ports       map[string][]servicePort
	Claims      map[string]claim
}

func renderSkeleton(t *testing.T) skeleton {
	t.Helper()
	if _, err := exec.LookPath(kubectlBinary); err != nil {
		t.Skipf("%s is not installed", kubectlBinary)
	}
	path := filepath.Join(otlptest.ModuleRoot(t), "deploy", "dev", "skeleton")
	rendered := outputOf(t, "", nil, kubectlBinary, "kustomize", path)
	found := skeleton{
		ConfigMaps:  manifesttest.ConfigMaps{},
		Deployments: map[string]document{},
		Selectors:   map[string]labelSet{},
		Ports:       map[string][]servicePort{},
		Claims:      map[string]claim{},
	}
	documents := manifesttest.Decode[document](t, path, []byte(rendered))
	for i := range documents {
		found.add(&documents[i])
	}
	return found
}

func (s *skeleton) add(doc *document) {
	switch doc.Kind {
	case configMapKind:
		s.ConfigMaps[doc.Metadata.Name] = doc.Data
	case deploymentKind:
		s.Deployments[doc.Metadata.Name] = *doc
	case serviceKind:
		s.Selectors[doc.Metadata.Name] = doc.Spec.Selector.Labels
		s.Ports[doc.Metadata.Name] = doc.Spec.Ports
	case claimKind:
		s.Claims[doc.Metadata.Name] = claim{
			AccessModes: doc.Spec.AccessModes,
			Storage:     doc.Spec.Resources.Requests.Storage,
		}
	}
}

func (s *skeleton) pod(t *testing.T, name string) podSpec {
	t.Helper()
	deployment, found := s.Deployments[name]
	if !found {
		t.Fatalf("no %s %s in the rendered skeleton", deploymentKind, name)
	}
	spec := deployment.Spec.Template.Spec
	if len(spec.Containers) != 1 {
		t.Fatalf("%s containers = %d, want 1", name, len(spec.Containers))
	}
	return spec
}

func (p *podSpec) containerPortNamed(name string) int {
	for _, port := range p.Containers[0].Ports {
		if port.Name == name {
			return port.ContainerPort
		}
	}
	return 0
}

func (p *podSpec) diskAt(path string) disk {
	return p.diskNamed(p.volumeAt(path))
}

func (p *podSpec) writableAt(path string) bool {
	for _, mount := range p.Containers[0].VolumeMounts {
		if mount.MountPath == path {
			return !mount.ReadOnly
		}
	}
	return false
}

func (p *podSpec) volumeAt(path string) string {
	for _, mount := range p.Containers[0].VolumeMounts {
		if mount.MountPath == path {
			return mount.Name
		}
	}
	return ""
}

func (s *skeleton) matchLabels() map[string]labelSet {
	found := map[string]labelSet{}
	for name := range s.Deployments {
		found[name] = s.Deployments[name].Spec.Selector.MatchLabels
	}
	return found
}

func (s *skeleton) podsSelectedBy(selector labelSet) []string {
	selected := []string{}
	for name := range s.Deployments {
		if selects(selector, s.Deployments[name].Spec.Template.Metadata.Labels) {
			selected = append(selected, name)
		}
	}
	slices.Sort(selected)
	return selected
}

func selects(selector, labels labelSet) bool {
	if len(selector) == 0 {
		return false
	}
	for key, value := range selector {
		if labels[key] != value {
			return false
		}
	}
	return true
}

func (p *podSpec) claimAt(path string) string {
	name := p.volumeAt(path)
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.PersistentVolumeClaim != nil {
			return volume.PersistentVolumeClaim.ClaimName
		}
	}
	return ""
}

func (p *podSpec) diskNamed(name string) disk {
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.EmptyDir != nil {
			return disk{
				Mounted:   true,
				OnDisk:    volume.EmptyDir.Medium == "",
				SizeLimit: volume.EmptyDir.SizeLimit != "",
			}
		}
	}
	return disk{}
}

func (s *skeleton) envOf(spec *podSpec) manifesttest.Env {
	return spec.Containers[0].Resolve(s.ConfigMaps)
}

func hardeningOf(spec *podSpec, env manifesttest.Env) hardening {
	container := spec.Containers[0]
	return hardening{
		NoServiceAccountToken: spec.AutomountServiceAccountToken != nil && !*spec.AutomountServiceAccountToken,
		PullsLocalImageOnly:   container.ImagePullPolicy == "Never",
		ReadyOn:               container.ReadinessProbe.HTTPGet.Path,
		LiveOn:                container.LivenessProbe.HTTPGet.Path,
		Pod:                   spec.SecurityContext,
		Container:             container.SecurityContext,
		MemoryLimit:           container.Resources.Limits.Memory,
		Env:                   env,
		Spool:                 spec.diskAt(env["CHECKPOINT_DIR"]),
	}
}

func TestSkeletonDeploymentIsHardenedAndFitsTheMemoryBudget(t *testing.T) {
	rendered := renderSkeleton(t)
	spec := rendered.pod(t, roleName)
	want := hardening{
		NoServiceAccountToken: true,
		PullsLocalImageOnly:   true,
		ReadyOn:               connectapi.ReadyPath,
		LiveOn:                connectapi.HealthPath,
		Pod: podContext{
			RunAsNonRoot: true,
			RunAsUser:    65532,
			RunAsGroup:   65532,
			FSGroup:      65532,
			SeccompProfile: struct {
				Type string `yaml:"type"`
			}{
				Type: "RuntimeDefault",
			},
		},
		Container: containerContext{
			AllowPrivilegeEscalation: new(false),
			ReadOnlyRootFilesystem:   true,
			Capabilities: struct {
				Drop []string `yaml:"drop"`
			}{
				Drop: []string{"ALL"},
			},
		},
		MemoryLimit: "2Gi",
		Env: manifesttest.Env{
			"OTLP_GRPC_ADDR":      "0.0.0.0:4317",
			"OTLP_HTTP_ADDR":      "0.0.0.0:4318",
			"OTLP_TLS_CERT_FILE":  "/otlp-tls/tls.crt",
			"OTLP_TLS_KEY_FILE":   "/otlp-tls/tls.key",
			"API_ADDR":            "0.0.0.0:8080",
			"PPROF_ADDR":          "127.0.0.1:6060",
			memoryLimitEnv:        "1632MiB",
			"NATS_URL":            "tls://nats:4222",
			"NATS_TLS_CA_FILE":    "/nats-ca/ca.crt",
			"NATS_CREDS_FILE":     "/creds/all.creds",
			"NATS_INBOX_PREFIX":   "_INBOX.all",
			"TOKENS_API_PREFIX":   "$JS.TOKENS.",
			"CHECKPOINT_DIR":      "/spool",
			"PARTITIONS":          "1",
			"STREAM_MAX_BYTES":    "2GiB",
			"SKETCH_MAX_ENTRIES":  "2097152",
			"TOMBSTONE_TTL":       "15s",
			"PAIRING_MAX_PENDING": "100000",
		},
		Spool: disk{
			Mounted:   true,
			OnDisk:    true,
			SizeLimit: true,
		},
	}
	got := hardeningOf(&spec, rendered.envOf(&spec))
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("skeleton deployment (-want +got):\n%s", diff)
	}
	if _, set := got.Env[selfTracingEnv]; set {
		t.Errorf("%s is set: a faultline node would be a phantom edge in the demo graph", selfTracingEnv)
	}
}

func TestSkeletonRollsOutOnePodAtATime(t *testing.T) {
	rendered := renderSkeleton(t)
	tests := []struct {
		name string
		want rollout
	}{
		{
			name: roleName,
			want: rollout{
				Replicas: 1,
				Strategy: "Recreate",
			},
		},
		{
			name: natsName,
			want: rollout{
				Replicas: 1,
				Strategy: "Recreate",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deployment := rendered.Deployments[tt.name]
			got := rollout{
				Replicas: deployment.Spec.Replicas,
				Strategy: deployment.Spec.Strategy.Type,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("one pod at a time keeps one graph and one store (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSkeletonDeploymentsKeepTheirImmutableSelectors(t *testing.T) {
	rendered := renderSkeleton(t)
	want := map[string]labelSet{
		roleName: {
			nameLabel:   roleName,
			partOfLabel: roleName,
		},
		natsName: {
			nameLabel:   natsName,
			partOfLabel: roleName,
		},
	}
	if diff := cmp.Diff(want, rendered.matchLabels()); diff != "" {
		t.Errorf("deployment selectors are immutable on a live cluster (-want +got):\n%s", diff)
	}
}

func TestSkeletonServicesSelectOnlyTheirOwnPods(t *testing.T) {
	rendered := renderSkeleton(t)
	want := podsByService{
		roleName: {roleName},
		natsName: {natsName},
	}
	got := podsByService{}
	for service, selector := range rendered.Selectors {
		got[service] = rendered.podsSelectedBy(selector)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("pods each service selects (-want +got):\n%s", diff)
	}
}

func TestSkeletonServicePublishesBothOTLPPortsAndTheAPI(t *testing.T) {
	rendered := renderSkeleton(t)
	spec := rendered.pod(t, roleName)
	want := map[int]int{
		4317: 4317,
		4318: 4318,
		8080: 8080,
	}
	got := map[int]int{}
	for _, published := range rendered.Ports[roleName] {
		got[published.Port] = spec.containerPortNamed(published.TargetPort)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("service port to container port (-want +got):\n%s", diff)
	}
}

type natsShape struct {
	Image         string
	ReadyOn       string
	ReadyPort     string
	ReadyScheme   string
	MonitorPort   int
	HTTPSPort     int64
	TLSMinVersion string
	StoreVolume   string
	StoreWritable bool
	StoreClaim    string
	Claim         claim
}

func TestSkeletonNATSServesJetStreamFromItsClaim(t *testing.T) {
	rendered := renderSkeleton(t)
	spec := rendered.pod(t, natsName)
	path := filepath.Join(otlptest.ModuleRoot(t), "deploy", "dev", "skeleton", natsConfigPath)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	settings, err := conf.Parse(strings.ReplaceAll(string(raw), includeLine, ""))
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	jetstream, _ := settings["jetstream"].(map[string]any)
	storeDir, _ := jetstream["store_dir"].(string)
	httpsPort, _ := settings["https_port"].(int64)
	tls, _ := settings["tls"].(map[string]any)
	tlsMinVersion, _ := tls["min_version"].(string)
	container := spec.Containers[0]
	got := natsShape{
		Image:         container.Image,
		ReadyOn:       container.ReadinessProbe.HTTPGet.Path,
		ReadyPort:     container.ReadinessProbe.HTTPGet.Port,
		ReadyScheme:   container.ReadinessProbe.HTTPGet.Scheme,
		HTTPSPort:     httpsPort,
		TLSMinVersion: tlsMinVersion,
		StoreVolume:   spec.volumeAt(storeDir),
		StoreWritable: spec.writableAt(storeDir),
		StoreClaim:    spec.claimAt(storeDir),
	}
	got.Claim = rendered.Claims[got.StoreClaim]
	got.MonitorPort = spec.containerPortNamed(got.ReadyPort)
	want := natsShape{
		Image:         pinnedVersion(t, natsImagePin),
		ReadyOn:       natsReadiness,
		ReadyPort:     "monitor",
		ReadyScheme:   "HTTPS",
		MonitorPort:   natsMonitorPort,
		HTTPSPort:     natsMonitorPort,
		TLSMinVersion: "1.3",
		StoreVolume:   natsStoreVolume,
		StoreWritable: true,
		StoreClaim:    natsStoreClaim,
		Claim: claim{
			AccessModes: []string{"ReadWriteOnce"},
			Storage:     "6Gi",
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("nats in the skeleton (-want +got):\n%s", diff)
	}
}

func TestTheNATSImageIsTheVersionOfTheServerInTheTests(t *testing.T) {
	image, _, _ := strings.Cut(pinnedVersion(t, natsImagePin), "@")
	if diff := cmp.Diff(natsName+":"+server.VERSION, image); diff != "" {
		t.Errorf("image of the demo against the server of go.mod (-want +got):\n%s", diff)
	}
}

func pinnedVersion(t *testing.T, pin string) string {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), "hack", "versions.env")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	for line := range strings.Lines(string(raw)) {
		if value, found := strings.CutPrefix(strings.TrimSpace(line), pin); found {
			return value
		}
	}
	t.Fatalf("%s has no %s", path, pin)
	return ""
}

func provisionPod(t *testing.T) podSpec {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), provisionJob)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var job document
	if err := yaml.Unmarshal(raw, &job); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	spec := job.Spec.Template.Spec
	if len(spec.Containers) != 1 {
		t.Fatalf("%s containers = %d, want 1", provisionJob, len(spec.Containers))
	}
	return spec
}

func (p *podSpec) secretAt(path string) string {
	name := p.volumeAt(path)
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.Secret != nil {
			return volume.Secret.SecretName
		}
	}
	return ""
}

func (p *podSpec) secretModeAt(path string) int {
	name := p.volumeAt(path)
	for _, volume := range p.Volumes {
		if volume.Name == name && volume.Secret != nil {
			return volume.Secret.DefaultMode
		}
	}
	return 0
}

type credsWiring struct {
	Secret        string
	SecretMode    int
	ReadOnly      bool
	CredsFile     string
	InboxPrefix   string
	APIPrefix     string
	ConfigMaps    []string
	Spool         disk
	WriteProbeSet bool
}

func credsWiringOf(spec *podSpec, env manifesttest.Env) credsWiring {
	return credsWiring{
		Secret:        spec.secretAt(credsMount),
		SecretMode:    spec.secretModeAt(credsMount),
		ReadOnly:      !spec.writableAt(credsMount),
		CredsFile:     env["NATS_CREDS_FILE"],
		InboxPrefix:   env["NATS_INBOX_PREFIX"],
		APIPrefix:     env["TOKENS_API_PREFIX"],
		ConfigMaps:    spec.Containers[0].ConfigMapNames(),
		Spool:         spec.diskAt(env["CHECKPOINT_DIR"]),
		WriteProbeSet: env["NATS_WRITE_PROBE"] != "",
	}
}

func TestSkeletonRolesAndTheProvisionJobEachReadTheirOwnCredsAndOneTopology(t *testing.T) {
	rendered := renderSkeleton(t)
	topology := []string{topologyName}
	tests := []struct {
		name string
		spec *podSpec
		want credsWiring
	}{
		{
			name: "the all role reads the all creds",
			spec: new(rendered.pod(t, roleName)),
			want: credsWiring{
				Secret:      "faultline-creds",
				SecretMode:  ownerReadOnly,
				ReadOnly:    true,
				CredsFile:   "/creds/all.creds",
				InboxPrefix: "_INBOX.all",
				APIPrefix:   "$JS.TOKENS.",
				ConfigMaps:  topology,
				Spool: disk{
					Mounted:   true,
					OnDisk:    true,
					SizeLimit: true,
				},
			},
		},
		{
			name: "the provision Job reads the provisioner creds and the topology of the roles",
			spec: new(provisionPod(t)),
			want: credsWiring{
				Secret:      "faultline-provisioner-creds",
				SecretMode:  ownerReadOnly,
				ReadOnly:    true,
				CredsFile:   "/creds/provisioner.creds",
				InboxPrefix: "_INBOX.provisioner",
				APIPrefix:   "$JS.TOKENS.",
				ConfigMaps:  topology,
				Spool: disk{
					Mounted:   true,
					OnDisk:    true,
					SizeLimit: true,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := rendered.envOf(tt.spec)
			if diff := cmp.Diff(tt.want, credsWiringOf(tt.spec, env)); diff != "" {
				t.Errorf("wiring of the pod (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSkeletonTopologyConfigMapHoldsEveryVariableTheProvisionSizesFrom(t *testing.T) {
	rendered := renderSkeleton(t)
	want := manifesttest.ConfigMap{
		"PARTITIONS":          "1",
		"STREAM_MAX_BYTES":    "2GiB",
		"CHECKPOINT_DIR":      "/spool",
		"SKETCH_MAX_ENTRIES":  "2097152",
		"TOMBSTONE_TTL":       "15s",
		"PAIRING_MAX_PENDING": "100000",
	}
	if diff := cmp.Diff(want, rendered.ConfigMaps[topologyName]); diff != "" {
		t.Errorf("%s (-want +got):\n%s", topologyName, diff)
	}
	pods := map[string]podSpec{
		roleName:     rendered.pod(t, roleName),
		provisionJob: provisionPod(t),
	}
	for name, spec := range pods {
		for key := range want {
			for _, variable := range spec.Containers[0].Env {
				if variable.Name == key {
					t.Errorf("%s sets %s itself: the topology must come from %s only", name, key, topologyName)
				}
			}
		}
	}
}

func TestSkeletonRoleServesOTLPWithAKeyPairFromAReadOnlySecret(t *testing.T) {
	rendered := renderSkeleton(t)
	spec := rendered.pod(t, roleName)
	env := rendered.envOf(&spec)
	type keyPair struct {
		Secret     string
		SecretMode int
		FSGroup    int
		ReadOnly   bool
		CertFile   string
		KeyFile    string
	}
	want := keyPair{
		Secret:     "faultline-otlp-tls",
		SecretMode: ownerReadOnly,
		FSGroup:    65532,
		ReadOnly:   true,
		CertFile:   otlpTLSMount + "/tls.crt",
		KeyFile:    otlpTLSMount + "/tls.key",
	}
	got := keyPair{
		Secret:     spec.secretAt(otlpTLSMount),
		SecretMode: spec.secretModeAt(otlpTLSMount),
		FSGroup:    spec.SecurityContext.FSGroup,
		ReadOnly:   !spec.writableAt(otlpTLSMount),
		CertFile:   env["OTLP_TLS_CERT_FILE"],
		KeyFile:    env["OTLP_TLS_KEY_FILE"],
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("otlp key pair (-want +got):\n%s", diff)
	}
}

func TestSkeletonNATSLoadsTheGeneratedAccountsFromASecret(t *testing.T) {
	rendered := renderSkeleton(t)
	spec := rendered.pod(t, natsName)
	path := filepath.Join(otlptest.ModuleRoot(t), "deploy", "dev", "skeleton", natsConfigPath)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	type accounts struct {
		Include    string
		Secret     string
		SecretMode int
		FSGroup    int
		ReadOnly   bool
	}
	want := accounts{
		Include:    includeLine,
		Secret:     "nats-accounts",
		SecretMode: ownerReadOnly,
		FSGroup:    65532,
		ReadOnly:   true,
	}
	got := accounts{
		Secret:     spec.secretAt(accountsMount),
		SecretMode: spec.secretModeAt(accountsMount),
		FSGroup:    spec.SecurityContext.FSGroup,
		ReadOnly:   !spec.writableAt(accountsMount),
	}
	if strings.Contains(string(raw), includeLine+"\n") {
		got.Include = includeLine
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("nats accounts (-want +got):\n%s", diff)
	}
}
