package main

import (
	"bytes"
	"crypto/x509"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/dnslabel"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	testNATSURL   = "nats://127.0.0.1:4222"
	testHostname  = "ingester-7f9c.faultline.svc"
	secretMarker  = "hunter2"
	userinfoURL   = "nats://faultline:" + secretMarker + "@127.0.0.1:4222"
	remoteNATSURL = "nats://10.0.0.1:4222"
	credsFileName = "faultline.creds"
)

var errTestNoHostname = errors.New("no hostname")

func podHostname() (string, error) {
	return testHostname, nil
}

func missingHostname() (string, error) {
	return "", errTestNoHostname
}

func TestLoadNATSDefaults(t *testing.T) {
	creds := natsjstest.WriteCreds(t)
	got, err := loadNATS(environment(map[string]string{
		envNATSURL:       testNATSURL,
		envNATSCredsFile: creds,
	}), podHostname, clock.System{})
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}

	want := natsConfig{
		URLs:           []string{testNATSURL},
		CredsFile:      creds,
		ConnectTimeout: 10 * time.Second,
		Instance:       "ingester-7f9c",
	}
	if diff := cmp.Diff(want, got, cmpopts.IgnoreFields(natsConfig{}, "Settings")); diff != "" {
		t.Errorf("loadNATS (-want +got):\n%s", diff)
	}
}

func TestLoadNATSTakesEveryURLAndFile(t *testing.T) {
	creds := regularfiletest.Write(t, credsFileName, []byte("creds"))
	lookup := environment(map[string]string{
		envNATSURL:            "nats://nats-0:4222, tls://nats-1.nats:4222",
		envNATSCredsFile:      creds,
		envNATSTLSCAFile:      creds,
		envNATSConnectTimeout: "3s",
		envInstance:           "ingester-a",
		envNATSInboxPrefix:    "_INBOX.ingester",
		envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
	})

	got, err := loadNATS(lookup, missingHostname, clock.System{})
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}

	want := natsConfig{
		URLs:           []string{"nats://nats-0:4222", "tls://nats-1.nats:4222"},
		CredsFile:      creds,
		TLSCAFile:      creds,
		ConnectTimeout: 3 * time.Second,
		Instance:       "ingester-a",
		InboxPrefix:    "_INBOX.ingester",
		APIPrefix:      tokens.IsolatedAPIPrefix,
	}
	if diff := cmp.Diff(want, got, cmpopts.IgnoreFields(natsConfig{}, "Settings")); diff != "" {
		t.Errorf("loadNATS (-want +got):\n%s", diff)
	}
}

func TestLoadNATSRefusesWhatItCannotDial(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    string
		wantErr error
	}{
		{
			name:    "no url",
			args:    map[string]string{},
			want:    "NATS_URL: required",
			wantErr: fielderr.ErrRequired,
		},
		{
			name: "an empty url",
			args: map[string]string{
				envNATSURL: "",
			},
			want:    "NATS_URL: empty value, unset the variable to use the default",
			wantErr: errEmpty,
		},
		{
			name: "credentials in the url name the creds file and never echo",
			args: map[string]string{
				envNATSURL: testNATSURL + "," + userinfoURL,
			},
			want:    "NATS_URL: url 2 carries credentials, keep them out of the url and set NATS_CREDS_FILE",
			wantErr: natsjs.ErrURLUserinfo,
		},
		{
			name: "a missing creds file",
			args: map[string]string{
				envNATSURL:       testNATSURL,
				envNATSCredsFile: "/nonexistent/faultline.creds",
			},
			want:    "NATS_CREDS_FILE: " + regularfile.Check("/nonexistent/faultline.creds").Error(),
			wantErr: os.ErrNotExist,
		},
		{
			name: "a connect timeout below a second",
			args: map[string]string{
				envNATSURL:            testNATSURL,
				envNATSConnectTimeout: "500ms",
			},
			want:    "NATS_CONNECT_TIMEOUT: 500ms must not be below 1s",
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "an instance that is not a DNS label",
			args: map[string]string{
				envNATSURL:  testNATSURL,
				envInstance: "Ingester_A",
			},
			want:    `INSTANCE: "Ingester_A" is not a DNS label of at most 63 bytes`,
			wantErr: dnslabel.ErrInvalid,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, set := tt.args[envNATSCredsFile]; !set {
				tt.args[envNATSCredsFile] = natsjstest.WriteCreds(t)
			}

			_, err := loadNATS(environment(tt.args), podHostname, clock.System{})

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("loadNATS (-want +got):\n%s", diff)
			}
			if strings.Contains(err.Error(), secretMarker) {
				t.Errorf("loadNATS = %q echoes the password", err)
			}
		})
	}
}

func TestTheInstanceComesFromTheHostname(t *testing.T) {
	tests := []struct {
		name    string
		args    func() (string, error)
		want    string
		wantErr error
	}{
		{
			name: "the first label of a pod hostname",
			args: podHostname,
			want: "ingester-7f9c",
		},
		{
			name: "a developer hostname, lowered",
			args: func() (string, error) {
				return "Dev-MacBook.local", nil
			},
			want: "dev-macbook",
		},
		{
			name:    "no hostname",
			args:    missingHostname,
			wantErr: errNoHostname,
		},
		{
			name:    "no hostname function",
			wantErr: errNoHostname,
		},
		{
			name: "a hostname that is no label",
			args: func() (string, error) {
				return "Under_Score.local", nil
			},
			wantErr: dnslabel.ErrInvalid,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadNATS(environment(map[string]string{
				envNATSURL:       testNATSURL,
				envNATSCredsFile: natsjstest.WriteCreds(t),
			}), tt.args, clock.System{})

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if diff := cmp.Diff(tt.want, got.Instance); diff != "" {
				t.Errorf("instance (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAMissingHostnameIsReportedOnceAgainstTheInstance(t *testing.T) {
	_, err := loadNATS(environment(map[string]string{
		envNATSURL:       testNATSURL,
		envNATSCredsFile: natsjstest.WriteCreds(t),
	}), missingHostname, clock.System{})

	if !errors.Is(err, errNoHostname) {
		t.Fatalf("loadNATS = %v, want %v", err, errNoHostname)
	}
	want := "INSTANCE: hostname unavailable, set INSTANCE: no hostname"
	if diff := cmp.Diff(want, err.Error()); diff != "" {
		t.Errorf("message (-want +got):\n%s", diff)
	}
}

func TestLoadStreamsDefaults(t *testing.T) {
	got, err := loadStreams(environment(map[string]string{}))
	if err != nil {
		t.Fatalf("loadStreams: %v", err)
	}

	want := natsjs.Topology{
		Partitions:           1,
		Replicas:             1,
		MaxBytesPerPartition: 2 << 30,
		DuplicateWindow:      5 * time.Minute,
		Compression:          natsjs.CompressionNone,
		ConfigVersion:        natsjs.StreamConfigVersion,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("loadStreams (-want +got):\n%s", diff)
	}
}

func TestLoadStreamsRefusesWhatTheStreamsCannotKeep(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    string
		wantErr error
	}{
		{
			name: "two partitions before step 11",
			args: map[string]string{
				envPartitions: "2",
			},
			want:    "PARTITIONS: 2 partitions, want 1 until the processor serves more",
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "an even replica count",
			args: map[string]string{
				envStreamReplicas: "2",
			},
			want:    "STREAM_REPLICAS: 2 replicas, want 1, 3 or 5",
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a stream below one GiB",
			args: map[string]string{
				envStreamMaxBytes: "512MiB",
			},
			want:    "STREAM_MAX_BYTES: 512MiB must not be below 1GiB",
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a dedup window shorter than the client retries",
			args: map[string]string{
				envDuplicateWindow: "1m",
			},
			want:    "STREAM_DUPLICATE_WINDOW: 1m0s must not be below 5m0s",
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "an unknown compression",
			args: map[string]string{
				envStreamCompression: "zstd",
			},
			want:    `STREAM_COMPRESSION: unknown value "zstd", want none or s2`,
			wantErr: errUnknownChoice,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadStreams(environment(tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadStreams = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("refusal line (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoadStreamsTakesEveryValue(t *testing.T) {
	lookup := environment(map[string]string{
		envStreamReplicas:    "3",
		envStreamMaxBytes:    "8GiB",
		envDuplicateWindow:   "15m",
		envStreamCompression: "s2",
	})

	got, err := loadStreams(lookup)
	if err != nil {
		t.Fatalf("loadStreams: %v", err)
	}

	want := natsjs.Topology{
		Partitions:           1,
		Replicas:             3,
		MaxBytesPerPartition: 8 << 30,
		DuplicateWindow:      15 * time.Minute,
		Compression:          natsjs.CompressionS2,
		ConfigVersion:        natsjs.StreamConfigVersion,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("loadStreams (-want +got):\n%s", diff)
	}
}

func TestLoadPublish(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    publishConfig
		wantErr error
	}{
		{
			name: "defaults",
			args: map[string]string{},
			want: publishConfig{
				Tenant:         "default",
				PublishTimeout: 2 * time.Second,
			},
		},
		{
			name: "a tenant and a timeout",
			args: map[string]string{
				envTenant:         "team-a",
				envPublishTimeout: "3s",
			},
			want: publishConfig{
				Tenant:         "team-a",
				PublishTimeout: 3 * time.Second,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadPublish(environment(tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadPublish = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("loadPublish (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAPublishTimeoutOutsideItsRangeRefusesToStartNamingItsVariable(t *testing.T) {
	for _, command := range []string{commandIngester, commandAll} {
		t.Run(command, func(t *testing.T) {
			values := processorEnvironment(t, map[string]string{
				envPublishTimeout: "5s",
			})
			assertRefusedWithTheLine(t, command, values, "PUBLISH_TIMEOUT: 5s must not be above 3s")
		})
	}
}

func TestTheNATSClientCertificateReachesTheConnection(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	client := authority.Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	cfg, err := loadNATS(environment(map[string]string{
		envNATSURL:         testNATSURL,
		envNATSTLSCertFile: client.CertFile,
		envNATSTLSKeyFile:  client.KeyFile,
	}), podHostname, clock.System{})
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}
	connector := connConfig(
		&cfg,
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		logtest.Logger(&logtest.Buffer{}),
	)
	difftest.Assert(t, "client certificate, the loaded settings", []any{
		tlsPair{
			CertFile: client.CertFile,
			KeyFile:  client.KeyFile,
		},
		true,
	}, []any{
		cfg.TLS,
		connector.NATS == cfg.Settings,
	})
}

func TestAClientCertificateWithoutRolePrefixesExitsWithTwo(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	client := authority.Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	values := anonymousEnvironment(t, map[string]string{
		envNATSTLSCertFile:    client.CertFile,
		envNATSTLSKeyFile:     client.KeyFile,
		envDirectoryAPIPrefix: string(natsjs.LocalAPIPrefix),
	})
	assertRefusedWithTheLine(t, commandIngester, values, "NATS_INBOX_PREFIX: required")
}

const (
	remotePlaintextURL = "nats://10.0.0.1:4222"
	remoteTLSURL       = "tls://10.0.0.1:4222"
	localhostURL       = "nats://localhost:4222"
	loopbackV6URL      = "nats://[::1]:4222"
	unparsedURL        = "nats://[::1"
)

type commandLoader struct {
	name string
	load func(current *process) error
}

func commandLoaders() []commandLoader {
	return []commandLoader{
		{
			name: commandIngester,
			load: func(current *process) error {
				_, err := loadIngester(current, clock.System{})
				return err
			},
		},
		{
			name: commandProcessor,
			load: func(current *process) error {
				_, err := loadProcessor(current, clock.System{})
				return err
			},
		},
		{
			name: commandAll,
			load: func(current *process) error {
				_, err := loadAll(current, clock.System{})
				return err
			},
		},
		{
			name: commandTokens,
			load: func(current *process) error {
				current.Args = []string{commandTokens, actionList}
				_, _, err := parseTokens(current, clock.System{})
				return err
			},
		},
	}
}

func roleLoaders() []commandLoader {
	return commandLoaders()[:3]
}

func unidentifiedEnvironment(t *testing.T, extra map[string]string) map[string]string {
	t.Helper()
	values := anonymousEnvironment(t, map[string]string{
		envNATSInboxPrefix:    natsjs.RoleInboxPrefix(rights.ProcessorName),
		envDirectoryAPIPrefix: string(natsjs.LocalAPIPrefix),
	})
	maps.Copy(values, extra)
	return values
}

const noNATSIdentity = envNATSCredsFile + ": required, or set " + envNATSTLSCertFile + " and " + envNATSTLSKeyFile

func TestEveryCommandExitsTwoWithoutANATSIdentity(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want tokensRun
	}{
		{
			name: "the ingester",
			args: []string{commandIngester},
		},
		{
			name: "the processor",
			args: []string{commandProcessor},
		},
		{
			name: "all",
			args: []string{commandAll},
		},
		{
			name: "provision",
			args: []string{commandProvision},
		},
		{
			name: "tokens",
			args: []string{commandTokens, actionList},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := unidentifiedEnvironment(t, nil)
			if _, err := loadNATS(environment(values), podHostname, clock.System{}); !errors.Is(err, natsjs.ErrNoIdentity) {
				t.Fatalf("loadNATS = %v, want %v before realMain starts a stack", err, natsjs.ErrNoIdentity)
			}
			var stderr bytes.Buffer
			stdout := regularfiletest.Open(t)

			code := realMain(&process{
				Args:           tt.args,
				Lookup:         environment(values),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stdout:         stdout,
				Stderr:         &stderr,
				Hostname:       podHostname,
				Notify:         signaltest.AlreadySignalled,
			})

			difftest.Assert(t, "refusal", tokensRun{
				Code:   exitConfig,
				Stderr: noNATSIdentity + "\n",
			}, tokensRun{
				Code:   code,
				Stdout: contentsOf(t, stdout.Name()),
				Stderr: stderr.String(),
			})
		})
	}
}

func TestAMissingClientCertificateBesideAValidKeyPrintsOnlyTheCertificateLine(t *testing.T) {
	client := tlstest.NewAuthority(t).Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	missing := filepath.Join(t.TempDir(), "client.pem")
	values := unidentifiedEnvironment(t, map[string]string{
		envNATSTLSCertFile: missing,
		envNATSTLSKeyFile:  client.KeyFile,
	})

	want := pairRefusal(t, envNATSTLSCertFile, envNATSTLSKeyFile, tlsPair{
		CertFile: missing,
		KeyFile:  client.KeyFile,
	})
	assertRefusedWithTheLine(t, commandProcessor, values, want)
}

func TestTheNATSIdentityIsCredsOrAClientCertificate(t *testing.T) {
	tests := []struct {
		name    string
		args    func(t *testing.T) map[string]string
		wantErr error
	}{
		{
			name: "neither creds nor a client certificate",
			args: func(*testing.T) map[string]string {
				return map[string]string{}
			},
			wantErr: natsjs.ErrNoIdentity,
		},
		{
			name: "creds alone",
			args: func(t *testing.T) map[string]string {
				return map[string]string{
					envNATSCredsFile: natsjstest.WriteCreds(t),
				}
			},
		},
		{
			name: "a client certificate pair alone",
			args: func(t *testing.T) map[string]string {
				client := tlstest.NewAuthority(t).Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
				return map[string]string{
					envNATSTLSCertFile: client.CertFile,
					envNATSTLSKeyFile:  client.KeyFile,
				}
			},
		},
	}
	for _, tt := range tests {
		for _, loader := range commandLoaders() {
			t.Run(tt.name+"/"+loader.name, func(t *testing.T) {
				err := loader.load(processOf(unidentifiedEnvironment(t, tt.args(t))))

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("%s = %v, want %v", loader.name, err, tt.wantErr)
				}
			})
		}
	}
}

func TestEveryRoleRequiresBothPrefixes(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    string
		wantErr error
	}{
		{
			name: "no inbox prefix",
			args: map[string]string{
				envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
			},
			want:    envNATSInboxPrefix + ": required",
			wantErr: fielderr.ErrRequired,
		},
		{
			name: "no tokens api prefix",
			args: map[string]string{
				envNATSInboxPrefix: "_INBOX.processor",
			},
			want:    envDirectoryAPIPrefix + ": required",
			wantErr: fielderr.ErrRequired,
		},
		{
			name: "an inbox prefix outside _INBOX",
			args: map[string]string{
				envNATSInboxPrefix:    "_REPLY.processor",
				envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
			},
			want: `NATS_INBOX_PREFIX: "_REPLY.processor": ` +
				"inbox prefix must be _INBOX. followed by lowercase letters or digits",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name: "an api prefix no account imports",
			args: map[string]string{
				envNATSInboxPrefix:    "_INBOX.processor",
				envDirectoryAPIPrefix: "$JS.OTHER.",
			},
			want:    `TOKENS_API_PREFIX: unknown tokens API prefix "$JS.OTHER.", want $JS.API. or $JS.TOKENS.`,
			wantErr: tokens.ErrUnknownAPIPrefix,
		},
	}
	for _, tt := range tests {
		for _, loader := range roleLoaders() {
			t.Run(tt.name+"/"+loader.name, func(t *testing.T) {
				values := anonymousEnvironment(t, tt.args)
				values[envNATSCredsFile] = natsjstest.WriteCreds(t)

				err := loader.load(processOf(values))

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("%s = %v, want %v", loader.name, err, tt.wantErr)
				}
				if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
					t.Errorf("%s (-want +got):\n%s", loader.name, diff)
				}
			})
		}
	}
}

func TestTheIngesterExitsWithTwoOnAnIdentityItsOwnersRefuse(t *testing.T) {
	directory := t.TempDir()
	missingCA := filepath.Join(directory, "ca.pem")
	missingCreds := filepath.Join(directory, "role.creds")
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "a creds file that is a directory",
			args: map[string]string{
				envNATSCredsFile: directory,
			},
			want: "NATS_CREDS_FILE: " + regularfile.Check(directory).Error(),
		},
		{
			name: "a missing CA file beside a plaintext url off loopback names only the CA file",
			args: map[string]string{
				envNATSTLSCAFile: missingCA,
				envNATSURL:       remoteNATSURL,
			},
			want: "NATS_TLS_CA_FILE: " + regularfile.Check(missingCA).Error(),
		},
		{
			name: "a missing creds file beside credentials in the url names only the creds file",
			args: map[string]string{
				envNATSCredsFile: missingCreds,
				envNATSURL:       userinfoURL,
			},
			want: "NATS_CREDS_FILE: " + regularfile.Check(missingCreds).Error(),
		},
		{
			name: "an inbox prefix outside _INBOX",
			args: map[string]string{
				envNATSInboxPrefix: "_REPLY.ingester",
			},
			want: `NATS_INBOX_PREFIX: "_REPLY.ingester": inbox prefix must be _INBOX. followed by lowercase letters or digits`,
		},
		{
			name: "an api prefix no account imports",
			args: map[string]string{
				envDirectoryAPIPrefix: "$JS.OTHER.",
			},
			want: `TOKENS_API_PREFIX: unknown tokens API prefix "$JS.OTHER.", want $JS.API. or $JS.TOKENS.`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := withIdentity(t, map[string]string{
				envNATSURL: testNATSURL,
			}, rights.IngesterName)
			maps.Copy(values, tt.args)
			assertRefusedWithTheLine(t, commandIngester, values, tt.want)
		})
	}
}

func TestAKeyWithoutItsCertificateOrCredsPrintsOnlyTheCertificateLine(t *testing.T) {
	values := withIdentity(t, map[string]string{
		envNATSURL: testNATSURL,
	}, rights.IngesterName)
	delete(values, envNATSCredsFile)
	values[envNATSTLSKeyFile] = tlstest.NewAuthority(t).Issue(t, natsClientName, x509.ExtKeyUsageClientAuth).KeyFile

	assertRefusedWithTheLine(t, commandIngester, values, "NATS_TLS_CERT_FILE: required with NATS_TLS_KEY_FILE")
}

type refusalOutcome struct {
	Code    int
	Refusal string
}

func refusalOf(code int, stderr string) string {
	if code != exitConfig {
		return ""
	}
	return stderr
}

func TestProvisionRequiresOnlyTheInboxPrefix(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want refusalOutcome
	}{
		{
			name: "no tokens api prefix passes the config and fails on the refused NATS",
			args: map[string]string{
				envNATSInboxPrefix: natsjs.RoleInboxPrefix(rights.ProvisionerName),
			},
			want: refusalOutcome{
				Code: exitFailure,
			},
		},
		{
			name: "no inbox prefix is refused",
			args: map[string]string{
				envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
			},
			want: refusalOutcome{
				Code:    exitConfig,
				Refusal: envNATSInboxPrefix + ": required\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := anonymousEnvironment(t, tt.args)
			values[envNATSURL] = natsjstest.RefusedURL(t)
			values[envNATSCredsFile] = natsjstest.WriteCreds(t)
			var stderr bytes.Buffer

			code := provisionCommand(&process{
				Lookup:   environment(values),
				Stderr:   &stderr,
				Hostname: podHostname,
				Notify:   signaltest.NewNotify().Context,
			})

			got := refusalOutcome{
				Code:    code,
				Refusal: refusalOf(code, stderr.String()),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("provision (-want +got):\n%s\nstderr:\n%s", diff, stderr.String())
			}
		})
	}
}

func TestTheTokensCommandNeedsNoPrefixes(t *testing.T) {
	current := processOf(map[string]string{
		envNATSURL:       testNATSURL,
		envNATSCredsFile: natsjstest.WriteCreds(t),
	})
	current.Args = []string{commandTokens, actionList}

	commandClock := clocktest.NewManual(time.Unix(0, 0))

	admin, _, err := parseTokens(current, commandClock)

	if err != nil {
		t.Fatalf("parseTokens = %v, want no prefix required", err)
	}
	if admin.NATS == (natsjs.ConnSettings{}) {
		t.Error("parseTokens built no NATS settings")
	}
}

func TestAPlaintextNATSURLOffLoopbackExitsWithTwo(t *testing.T) {
	tests := []struct {
		name    string
		args    func(t *testing.T) map[string]string
		want    string
		wantErr error
	}{
		{
			name:    "a remote IP over nats://",
			args:    urlsOnly(remotePlaintextURL),
			want:    "NATS_URL: url 1 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
			wantErr: netaddr.ErrNotLoopback,
		},
		{
			name:    "localhost is a name and not a loopback literal",
			args:    urlsOnly(localhostURL),
			want:    "NATS_URL: url 1 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
			wantErr: netaddr.ErrNotLoopback,
		},
		{
			name:    "one loopback and one remote plaintext url",
			args:    urlsOnly(testNATSURL + "," + remotePlaintextURL),
			want:    "NATS_URL: url 2 is not a loopback IP literal and needs TLS, use tls:// or set NATS_TLS_CA_FILE",
			wantErr: netaddr.ErrNotLoopback,
		},
		{
			name:    "a url that does not parse fails closed on its shape alone",
			args:    urlsOnly(unparsedURL),
			want:    "NATS_URL: url 1 must be nats://host:port or tls://host:port",
			wantErr: natsjs.ErrURLShape,
		},
		{
			name: "a remote IP over tls://",
			args: urlsOnly(remoteTLSURL),
		},
		{
			name: "a remote IP over nats:// with a CA file",
			args: func(t *testing.T) map[string]string {
				return map[string]string{
					envNATSURL:       remotePlaintextURL,
					envNATSTLSCAFile: tlstest.NewAuthority(t).CAFile,
				}
			},
		},
		{
			name: "a remote IP over nats:// with a client certificate",
			args: func(t *testing.T) map[string]string {
				client := tlstest.NewAuthority(t).Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
				return map[string]string{
					envNATSURL:         remotePlaintextURL,
					envNATSTLSCertFile: client.CertFile,
					envNATSTLSKeyFile:  client.KeyFile,
				}
			},
		},
		{
			name: "the v4 loopback over nats://",
			args: urlsOnly(testNATSURL),
		},
		{
			name: "the v6 loopback over nats://",
			args: urlsOnly(loopbackV6URL),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := withIdentity(t, tt.args(t), rights.IngesterName)

			_, err := loadNATS(environment(values), podHostname, clock.System{})

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil {
				return
			}
			values[envCheckpointDir] = t.TempDir()
			assertRefusedWithTheLine(t, commandIngester, values, tt.want)
		})
	}
}

func urlsOnly(urls string) func(*testing.T) map[string]string {
	return func(*testing.T) map[string]string {
		return map[string]string{
			envNATSURL: urls,
		}
	}
}

func TestATenantTheRecordsCannotCarryRefusesToStartNamingItsVariable(t *testing.T) {
	for _, command := range []string{commandIngester, commandAll} {
		t.Run(command, func(t *testing.T) {
			values := processorEnvironment(t, map[string]string{
				envTenant: brokenTenant,
			})
			want := `TENANT: journal record tenant invalid: ` +
				`"not a tenant!" is not a DNS label of at most 63 bytes`
			assertRefusedWithTheLine(t, command, values, want)
		})
	}
}
