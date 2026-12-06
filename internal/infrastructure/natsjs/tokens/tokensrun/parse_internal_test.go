package tokensrun

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
)

const (
	oneReplica     = 1
	envTenant      = "orders"
	flaggedTenant  = "shop"
	revokedID      = "secondtoken2"
	groupReadable  = fs.FileMode(0o640)
	worldReadable  = fs.FileMode(0o604)
	sharedStdout   = "that others can read: pass --output-file <path> instead of --stdout"
	invalidTenant  = "--tenant: journal record tenant invalid: \"Shop_1\" is not a DNS label of at most 63 bytes"
	malformedID    = "revoke \"NOT-AN-ID\": malformed ingest token"
	unknownFlag    = usage + "\nflag provided but not defined: -ttl"
	replicasRefuse = "STREAM_REPLICAS: not a number"
	tenantRefuse   = "TENANT: not a DNS label"
	natsRefuse     = "NATS_URL: required"
)

var (
	errReplicas = errors.New(replicasRefuse)
	errTenant   = errors.New(tenantRefuse)
	errNATS     = errors.New(natsRefuse)
)

type parseArgs struct {
	Command     []string
	StdoutMode  fs.FileMode
	ReplicasErr error
	TenantErr   error
	NATSErr     error
}

type parsed struct {
	Replicas int
	Tenant   string
	File     string
	ID       credential.ID
	Dials    bool
	Refusal  string
}

func stdoutFile(t *testing.T, mode fs.FileMode) *os.File {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("close stdout: %v", err)
		}
	})
	if err := file.Chmod(mode); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	return file
}

func parseEnv(t *testing.T, args *parseArgs, nats natsjs.ConnSettings) *Env {
	t.Helper()
	return &Env{
		Replicas: func() (int, error) {
			return oneReplica, args.ReplicasErr
		},
		Tenant: func() (string, error) {
			return envTenant, args.TenantErr
		},
		NATS: func() (natsjs.ConnSettings, error) {
			return nats, args.NATSErr
		},
		Terminal: stdoutFile(t, stdoutMode(args.StdoutMode)),
	}
}

func stdoutMode(mode fs.FileMode) fs.FileMode {
	if mode == 0 {
		return ownerOnly
	}
	return mode
}

func refusalText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestParseReadsEachActionAndRefusesWhatItCannotRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	tests := []struct {
		name    string
		args    parseArgs
		want    parsed
		wantErr error
	}{
		{
			name: "init takes the replicas",
			args: parseArgs{
				Command: []string{"init"},
			},
			want: parsed{
				Replicas: oneReplica,
				Dials:    true,
			},
		},
		{
			name: "list takes nothing more",
			args: parseArgs{
				Command: []string{"list"},
			},
			want: parsed{
				Dials: true,
			},
		},
		{
			name: "revoke takes the id",
			args: parseArgs{
				Command: []string{"revoke", revokedID},
			},
			want: parsed{
				ID:    revokedID,
				Dials: true,
			},
		},
		{
			name: "issue without the flag takes the tenant from the environment",
			args: parseArgs{
				Command: []string{"issue", "--stdout"},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				Dials:    true,
			},
		},
		{
			name: "the tenant flag overrides the environment",
			args: parseArgs{
				Command:   []string{"issue", "--stdout", "--tenant=" + flaggedTenant},
				TenantErr: errTenant,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   flaggedTenant,
				Dials:    true,
			},
		},
		{
			name: "issue into a file",
			args: parseArgs{
				Command: []string{"issue", "--output-file", path},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				File:     path,
				Dials:    true,
			},
		},
		{
			name: "list with an argument",
			args: parseArgs{
				Command: []string{"list", "extra"},
			},
			want: parsed{
				Dials:   true,
				Refusal: usage,
			},
			wantErr: errUsage,
		},
		{
			name: "init with an argument still reads the replicas",
			args: parseArgs{
				Command: []string{"init", "extra"},
			},
			want: parsed{
				Replicas: oneReplica,
				Dials:    true,
				Refusal:  usage,
			},
			wantErr: errUsage,
		},
		{
			name: "revoke without an id",
			args: parseArgs{
				Command: []string{"revoke"},
			},
			want: parsed{
				Dials:   true,
				Refusal: usage,
			},
			wantErr: errUsage,
		},
		{
			name: "revoke of a malformed id",
			args: parseArgs{
				Command: []string{"revoke", "NOT-AN-ID"},
			},
			want: parsed{
				Dials:   true,
				Refusal: malformedID,
			},
			wantErr: credential.ErrMalformed,
		},
		{
			name: "issue with an unknown flag",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--ttl=1h"},
			},
			want: parsed{
				Dials:   true,
				Refusal: unknownFlag,
			},
			wantErr: errUsage,
		},
		{
			name: "issue with a stray argument",
			args: parseArgs{
				Command: []string{"issue", "--stdout", flaggedTenant},
			},
			want: parsed{
				Dials:   true,
				Refusal: usage,
			},
			wantErr: errUsage,
		},
		{
			name: "issue for an invalid tenant",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--tenant=Shop_1"},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   "Shop_1",
				Dials:    true,
				Refusal:  invalidTenant,
			},
			wantErr: record.ErrInvalidTenant,
		},
		{
			name: "issue to a stdout that is not a terminal",
			args: parseArgs{
				Command: []string{"issue"},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				Dials:    true,
				Refusal:  "stdout is not a terminal: pass --output-file <path> or --stdout",
			},
			wantErr: errNoOutput,
		},
		{
			name: "issue to both outputs",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--output-file", path},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				File:     path,
				Dials:    true,
				Refusal:  "pass only one of --output-file and --stdout",
			},
			wantErr: errTwoOutputs,
		},
		{
			name: "issue to a stdout file the group reads",
			args: parseArgs{
				Command:    []string{"issue", "--stdout"},
				StdoutMode: groupReadable,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				Dials:    true,
				Refusal:  "stdout is a file with mode -rw-r----- " + sharedStdout,
			},
			wantErr: errSharedStdout,
		},
		{
			name: "issue to a stdout file everyone reads",
			args: parseArgs{
				Command:    []string{"issue", "--stdout"},
				StdoutMode: worldReadable,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				Dials:    true,
				Refusal:  "stdout is a file with mode -rw----r-- " + sharedStdout,
			},
			wantErr: errSharedStdout,
		},
		{
			name: "every environment refusal of issue is reported",
			args: parseArgs{
				Command:     []string{"issue", "--stdout"},
				ReplicasErr: errReplicas,
				TenantErr:   errTenant,
				NATSErr:     errNATS,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   envTenant,
				Dials:    true,
				Refusal:  tenantRefuse + "\n" + replicasRefuse + "\n" + natsRefuse,
			},
			wantErr: errReplicas,
		},
		{
			name: "init reports the replicas refusal",
			args: parseArgs{
				Command:     []string{"init"},
				ReplicasErr: errReplicas,
			},
			want: parsed{
				Replicas: oneReplica,
				Dials:    true,
				Refusal:  replicasRefuse,
			},
			wantErr: errReplicas,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nats := natsunittest.Settings(t, rightstest.ConnOptions(t, rights.TokensName, "nats://127.0.0.1:4222"))

			request, err := Parse(tt.args.Command, parseEnv(t, &tt.args, nats))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Parse = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "request", tt.want, parsed{
				Replicas: request.Replicas,
				Tenant:   request.Tenant,
				File:     request.File,
				ID:       request.ID,
				Dials:    request.NATS == nats && request.action.run != nil,
				Refusal:  refusalText(err),
			})
		})
	}
}
