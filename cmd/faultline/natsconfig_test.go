package main

import (
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	testNATSURL   = "nats://127.0.0.1:4222"
	testHostname  = "ingester-7f9c.faultline.svc"
	secretMarker  = "hunter2"
	userinfoURL   = "nats://faultline:" + secretMarker + "@127.0.0.1:4222"
	credsFileName = "faultline.creds"
	credsFileMode = 0o600
)

var errTestNoHostname = errors.New("no hostname")

func podHostname() (string, error) {
	return testHostname, nil
}

func missingHostname() (string, error) {
	return "", errTestNoHostname
}

func TestLoadNATSDefaults(t *testing.T) {
	got, err := loadNATS(environment(map[string]string{
		envNATSURL: testNATSURL,
	}), podHostname)
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}

	want := natsConfig{
		URLs:           []string{testNATSURL},
		ConnectTimeout: 10 * time.Second,
		Instance:       "ingester-7f9c",
		APIPrefix:      natsjs.LocalAPIPrefix,
		Mode:           natsjs.VerifyShared,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("loadNATS (-want +got):\n%s", diff)
	}
}

func TestLoadNATSTakesEveryURLAndFile(t *testing.T) {
	creds := filepath.Join(t.TempDir(), credsFileName)
	if err := os.WriteFile(creds, []byte("creds"), credsFileMode); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	lookup := environment(map[string]string{
		envNATSURL:            "nats://nats-0:4222, tls://nats-1.nats:4222",
		envNATSCredsFile:      creds,
		envNATSTLSCAFile:      creds,
		envNATSConnectTimeout: "3s",
		envInstance:           "ingester-a",
		envNATSWriteProbe:     "warn",
		envNATSInboxPrefix:    "_INBOX.ingester",
		envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
	})

	got, err := loadNATS(lookup, missingHostname)
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}

	want := natsConfig{
		URLs:           []string{"nats://nats-0:4222", "tls://nats-1.nats:4222"},
		CredsFile:      creds,
		TLSCAFile:      creds,
		ConnectTimeout: 3 * time.Second,
		Instance:       "ingester-a",
		WriteProbe:     probeWarn,
		InboxPrefix:    "_INBOX.ingester",
		APIPrefix:      tokens.IsolatedAPIPrefix,
		Mode:           natsjs.VerifyProvisioned,
	}
	if diff := cmp.Diff(want, got); diff != "" {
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
			wantErr: errRequired,
		},
		{
			name: "an empty url",
			args: map[string]string{
				envNATSURL: "",
			},
			want:    "NATS_URL: empty value",
			wantErr: errEmpty,
		},
		{
			name: "credentials in the url",
			args: map[string]string{
				envNATSURL: testNATSURL + "," + userinfoURL,
			},
			want:    "NATS_URL: url 2 carries credentials, put them in NATS_CREDS_FILE",
			wantErr: errURLUserinfo,
		},
		{
			name: "the same url twice",
			args: map[string]string{
				envNATSURL: testNATSURL + "," + testNATSURL,
			},
			want:    "NATS_URL: url 2 repeats an earlier url",
			wantErr: errDuplicateURL,
		},
		{
			name: "another scheme",
			args: map[string]string{
				envNATSURL: "http://127.0.0.1:4222",
			},
			want:    "NATS_URL: url 1 must be nats://host:port or tls://host:port",
			wantErr: errURLShape,
		},
		{
			name: "no port",
			args: map[string]string{
				envNATSURL: "nats://127.0.0.1",
			},
			want:    "url 1 must be nats://host:port or tls://host:port (address 127.0.0.1: missing port in address)",
			wantErr: errURLShape,
		},
		{
			name: "a path after the port",
			args: map[string]string{
				envNATSURL: "nats://127.0.0.1:4222/x",
			},
			wantErr: errURLShape,
		},
		{
			name: "a url that does not parse never echoes its text",
			args: map[string]string{
				envNATSURL: "nats://faultline:" + secretMarker + "@[::1",
			},
			want:    "NATS_URL: url 1 must be nats://host:port or tls://host:port",
			wantErr: errURLShape,
		},
		{
			name: "a missing creds file",
			args: map[string]string{
				envNATSURL:       testNATSURL,
				envNATSCredsFile: "/nonexistent/faultline.creds",
			},
			wantErr: os.ErrNotExist,
		},
		{
			name: "a connect timeout below a second",
			args: map[string]string{
				envNATSURL:            testNATSURL,
				envNATSConnectTimeout: "500ms",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "an instance that is not a DNS label",
			args: map[string]string{
				envNATSURL:  testNATSURL,
				envInstance: "Ingester_A",
			},
			want:    `INSTANCE: "Ingester_A" is not a DNS label of at most 63 bytes`,
			wantErr: errNotDNSLabel,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadNATS(environment(tt.args), podHostname)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("loadNATS = %q, want it to contain %q", err, tt.want)
			}
			if strings.Contains(err.Error(), secretMarker) {
				t.Errorf("loadNATS = %q echoes the password", err)
			}
		})
	}
}

func TestCredsRequireBothPrefixes(t *testing.T) {
	creds := filepath.Join(t.TempDir(), credsFileName)
	if err := os.WriteFile(creds, []byte("creds"), credsFileMode); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	tests := []struct {
		name    string
		args    map[string]string
		want    string
		wantErr error
	}{
		{
			name: "no creds needs neither prefix",
			args: map[string]string{},
		},
		{
			name: "creds without an inbox prefix",
			args: map[string]string{
				envNATSCredsFile:      creds,
				envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
			},
			want:    envNATSInboxPrefix,
			wantErr: errRequired,
		},
		{
			name: "creds without a tokens api prefix",
			args: map[string]string{
				envNATSCredsFile:   creds,
				envNATSInboxPrefix: "_INBOX.processor",
			},
			want:    envDirectoryAPIPrefix,
			wantErr: errRequired,
		},
		{
			name: "an inbox prefix outside _INBOX",
			args: map[string]string{
				envNATSCredsFile:      creds,
				envNATSInboxPrefix:    "_REPLY.processor",
				envDirectoryAPIPrefix: string(tokens.IsolatedAPIPrefix),
			},
			want:    envNATSInboxPrefix,
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name: "an api prefix no account imports",
			args: map[string]string{
				envNATSCredsFile:      creds,
				envNATSInboxPrefix:    "_INBOX.processor",
				envDirectoryAPIPrefix: "$JS.OTHER.",
			},
			want:    envDirectoryAPIPrefix,
			wantErr: tokens.ErrUnknownAPIPrefix,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args[envNATSURL] = testNATSURL

			_, err := loadBase(processOf(tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadBase = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil {
				return
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("loadBase = %q, want it to name %q", err, tt.want)
			}
		})
	}
}

func TestTheTokensCommandNeedsNoPrefixes(t *testing.T) {
	creds := filepath.Join(t.TempDir(), credsFileName)
	if err := os.WriteFile(creds, []byte("creds"), credsFileMode); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	current := processOf(map[string]string{
		envNATSURL:       testNATSURL,
		envNATSCredsFile: creds,
	})
	current.Args = []string{commandTokens, actionList}

	request, _, err := parseTokens(current)

	if err != nil {
		t.Fatalf("parseTokens = %v, want no prefix required", err)
	}
	if diff := cmp.Diff(natsjs.LocalAPIPrefix, request.nats.APIPrefix); diff != "" {
		t.Errorf("api prefix (-want +got):\n%s", diff)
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
			args: func() (string, error) { return "Dev-MacBook.local", nil },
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
			name:    "a hostname that is no label",
			args:    func() (string, error) { return "under_score", nil },
			wantErr: errNotDNSLabel,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadNATS(environment(map[string]string{envNATSURL: testNATSURL}), tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got.Instance); diff != "" {
				t.Errorf("instance (-want +got):\n%s", diff)
			}
		})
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
	if err := got.Validate(); err != nil {
		t.Errorf("the default topology is invalid: %v", err)
	}
}

func TestLoadStreamsRefusesWhatTheStreamsCannotKeep(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		wantErr error
	}{
		{
			name: "two partitions before step 11",
			args: map[string]string{
				envPartitions: "2",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "an even replica count",
			args: map[string]string{
				envStreamReplicas: "2",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "seven replicas",
			args: map[string]string{
				envStreamReplicas: "7",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "a stream below one GiB",
			args: map[string]string{
				envStreamMaxBytes: "512MiB",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "a dedup window shorter than the client retries",
			args: map[string]string{
				envDuplicateWindow: "1m",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "an unknown compression",
			args: map[string]string{
				envStreamCompression: "zstd",
			},
			wantErr: errUnknownChoice,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadStreams(environment(tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("loadStreams = %v, want %v", err, tt.wantErr)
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
		{
			name: "a tenant that is not a label",
			args: map[string]string{
				envTenant: "Team A",
			},
			want: publishConfig{
				Tenant:         "default",
				PublishTimeout: 2 * time.Second,
			},
			wantErr: record.ErrInvalidTenant,
		},
		{
			name: "a timeout above the client deadline",
			args: map[string]string{
				envPublishTimeout: "5s",
			},
			want: publishConfig{
				Tenant:         "default",
				PublishTimeout: 2 * time.Second,
			},
			wantErr: errOutOfRange,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadPublish(environment(tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadPublish = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("loadPublish (-want +got):\n%s", diff)
			}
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
	}), podHostname)
	if err != nil {
		t.Fatalf("loadNATS: %v", err)
	}
	connector := newConnUnit(&cfg, newLifecycle(testLogger(&logBuffer{})), testLogger(&logBuffer{}))
	assertDiff(t, "client certificate", tlsPair{
		CertFile: client.CertFile,
		KeyFile:  client.KeyFile,
	}, tlsPair{
		CertFile: connector.options.TLSCertFile,
		KeyFile:  connector.options.TLSKeyFile,
	})
}

func TestTheVerifyModeFollowsCredentials(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	client := authority.Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	creds := writeCreds(t)
	tests := []struct {
		name string
		args map[string]string
		want natsjs.VerifyMode
	}{
		{
			name: "no credentials share the topology",
			args: map[string]string{},
			want: natsjs.VerifyShared,
		},
		{
			name: "creds verify the provisioned topology",
			args: map[string]string{
				envNATSCredsFile: creds,
			},
			want: natsjs.VerifyProvisioned,
		},
		{
			name: "a client certificate alone verifies the provisioned topology",
			args: map[string]string{
				envNATSTLSCertFile: client.CertFile,
				envNATSTLSKeyFile:  client.KeyFile,
			},
			want: natsjs.VerifyProvisioned,
		},
		{
			name: "creds and a client certificate verify the provisioned topology",
			args: map[string]string{
				envNATSCredsFile:   creds,
				envNATSTLSCertFile: client.CertFile,
				envNATSTLSKeyFile:  client.KeyFile,
			},
			want: natsjs.VerifyProvisioned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args[envNATSURL] = testNATSURL
			cfg, err := loadNATS(environment(tt.args), podHostname)
			if err != nil {
				t.Fatalf("loadNATS: %v", err)
			}
			assertDiff(t, "verify mode", tt.want, cfg.Mode)
		})
	}
}

func TestEveryRoleHandsTheVerifyModeToItsJournalAndPartition(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	client := authority.Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	type want struct {
		IngesterJournal    natsjs.VerifyMode
		AllJournal         natsjs.VerifyMode
		AllPartition       natsjs.VerifyMode
		ProcessorPartition natsjs.VerifyMode
	}
	tests := []struct {
		name string
		args map[string]string
		want want
	}{
		{
			name: "no credentials share the topology",
			args: anonymousEnvironment(t, nil),
			want: want{
				IngesterJournal:    natsjs.VerifyShared,
				AllJournal:         natsjs.VerifyShared,
				AllPartition:       natsjs.VerifyShared,
				ProcessorPartition: natsjs.VerifyShared,
			},
		},
		{
			name: "creds verify the provisioned topology",
			args: credsValues(t, testNATSURL, rights.ProcessorName, nil),
			want: want{
				IngesterJournal:    natsjs.VerifyProvisioned,
				AllJournal:         natsjs.VerifyProvisioned,
				AllPartition:       natsjs.VerifyProvisioned,
				ProcessorPartition: natsjs.VerifyProvisioned,
			},
		},
		{
			name: "a client certificate alone verifies the provisioned topology",
			args: anonymousEnvironment(t, map[string]string{
				envNATSTLSCertFile:    client.CertFile,
				envNATSTLSKeyFile:     client.KeyFile,
				envNATSInboxPrefix:    natsjs.RoleInboxPrefix(commandProcessor),
				envDirectoryAPIPrefix: string(natsjs.LocalAPIPrefix),
			}),
			want: want{
				IngesterJournal:    natsjs.VerifyProvisioned,
				AllJournal:         natsjs.VerifyProvisioned,
				AllPartition:       natsjs.VerifyProvisioned,
				ProcessorPartition: natsjs.VerifyProvisioned,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ingester, ingesterErr := loadIngester(processOf(tt.args))
			all, allErr := loadAll(processOf(tt.args))
			processor, processorErr := loadProcessor(processOf(tt.args))
			if err := errors.Join(ingesterErr, allErr, processorErr); err != nil {
				t.Fatalf("load: %v", err)
			}
			logger := testLogger(&logBuffer{})
			life := newLifecycle(logger)
			assertDiff(t, "verify mode", tt.want, want{
				IngesterJournal:    journalModeOf(t, ingesterStack(&ingester, life, logger)),
				AllJournal:         journalModeOf(t, allStack(&all, life, logger)),
				AllPartition:       all.Partition.Mode,
				ProcessorPartition: processor.Partition.Mode,
			})
		})
	}
}

func journalModeOf(t *testing.T, role *stack) natsjs.VerifyMode {
	t.Helper()
	index := slices.IndexFunc(role.layers, func(entry layer) bool {
		return entry.name == layerJournal
	})
	if index < 0 {
		t.Fatalf("the stack has no %s layer", layerJournal)
	}
	unit, ok := role.layers[index].unit.(*journalUnit)
	if !ok {
		t.Fatalf("the %s layer runs %T", layerJournal, role.layers[index].unit)
	}
	return unit.mode
}

func TestAClientCertificateWithoutRolePrefixesExitsWithTwo(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	client := authority.Issue(t, natsClientName, x509.ExtKeyUsageClientAuth)
	values := anonymousEnvironment(t, map[string]string{
		envNATSTLSCertFile: client.CertFile,
		envNATSTLSKeyFile:  client.KeyFile,
	})
	assertRefusedBeforeItsStack(t, commandIngester, values, envNATSInboxPrefix+": "+errRequired.Error())
}
