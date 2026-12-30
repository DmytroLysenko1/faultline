package tokenscli

import (
	"bytes"
	"cmp"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/cliusage"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	oneReplica     = 1
	envTenant      = "orders"
	revokedID      = "secondtoken2"
	groupReadable  = fs.FileMode(0o640)
	worldReadable  = fs.FileMode(0o604)
	sharedStdout   = "that others can read: pass --output-file <path> instead of --stdout"
	rejectedTenant = "Shop_1"
	tenantRefused  = "tenant refused"
	invalidTenant  = "--tenant: " + tenantRefused
	wantUsage      = "usage: faultline tokens init | issue [--tenant <tenant>] (--output-file <path> | --stdout) | " +
		"revoke <id> | list"
	unknownFlag    = wantUsage + "\nflag provided but not defined: -ttl"
	replicasRefuse = "REPLICAS_VARIABLE: not a number"
	tenantRefuse   = "TENANT_VARIABLE: not a DNS label"
	natsRefuse     = "URL_VARIABLE: required"
)

var (
	errReplicas = errors.New(replicasRefuse)
	errTenant   = errors.New(tenantRefuse)
	errNATS     = errors.New(natsRefuse)
	errRejected = errors.New(tenantRefused)
)

type parseArgs struct {
	Command     []string
	StdoutMode  fs.FileMode
	ReplicasErr error
	EnvTenant   string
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
	file := filetest.Open(t)
	if err := file.Chmod(mode); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	return file
}

func parseEnv(t *testing.T, args *parseArgs) *Env {
	t.Helper()
	return &Env{
		Replicas: func() (int, error) {
			return oneReplica, args.ReplicasErr
		},
		Tenant: func() (string, error) {
			return cmp.Or(args.EnvTenant, envTenant), args.TenantErr
		},
		CheckTenant: func(tenant string) error {
			if tenant == rejectedTenant {
				return errRejected
			}
			return nil
		},
		Connection: func() error {
			return args.NATSErr
		},
		Terminal: stdoutFile(t, stdoutMode(args.StdoutMode)),
	}
}

func stdoutMode(mode fs.FileMode) fs.FileMode {
	if mode == 0 {
		return filetest.FileMode
	}
	return mode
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
				Command:   []string{"issue", "--stdout", "--tenant=" + tenanttest.Tenant},
				TenantErr: errTenant,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   tenanttest.Tenant,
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
				Refusal: wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "init with an argument still reads the replicas",
			args: parseArgs{
				Command: []string{"init", "extra"},
			},
			want: parsed{
				Replicas: oneReplica,
				Dials:    true,
				Refusal:  wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "revoke without an id",
			args: parseArgs{
				Command: []string{"revoke"},
			},
			want: parsed{
				Dials:   true,
				Refusal: wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "revoke of a malformed id",
			args: parseArgs{
				Command: []string{"revoke", "NOT-AN-ID"},
			},
			want: parsed{
				Dials:   true,
				Refusal: "revoke \"NOT-AN-ID\": " + credential.ErrMalformed.Error(),
			},
			wantErr: credential.ErrMalformed,
		},
		{
			name: "help after an action that does not exist",
			args: parseArgs{
				Command: []string{"rotate", "-h"},
			},
			want: parsed{
				Refusal: wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "help after a stray argument",
			args: parseArgs{
				Command: []string{"list", "extra", "-h"},
			},
			want: parsed{
				Dials:   true,
				Refusal: wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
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
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "issue with a stray argument",
			args: parseArgs{
				Command: []string{"issue", "--stdout", tenanttest.Tenant},
			},
			want: parsed{
				Dials:   true,
				Refusal: wantUsage,
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "issue for an invalid tenant",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--tenant=" + rejectedTenant},
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   rejectedTenant,
				Dials:    true,
				Refusal:  invalidTenant,
			},
			wantErr: errRejected,
		},
		{
			name: "issue for an environment tenant the records cannot carry",
			args: parseArgs{
				Command:   []string{"issue", "--stdout"},
				EnvTenant: rejectedTenant,
			},
			want: parsed{
				Replicas: oneReplica,
				Tenant:   rejectedTenant,
				Dials:    true,
				Refusal:  "tokenscli.Tenant: " + tenantRefused,
			},
			wantErr: errRejected,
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
			request, err := Parse(tt.args.Command, parseEnv(t, &tt.args))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Parse = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "request", tt.want, parsed{
				Replicas: request.Replicas,
				Tenant:   request.Tenant,
				File:     request.File,
				ID:       request.ID,
				Dials:    request.action.run != nil,
				Refusal:  difftest.ErrText(err),
			})
		})
	}
}

func processStderr(t *testing.T) *os.File {
	t.Helper()
	replaced := filetest.Open(t)
	original := os.Stderr
	os.Stderr = replaced
	t.Cleanup(func() {
		os.Stderr = original
	})
	return replaced
}

func TestHelpPrintsTheUsageWithoutTheEnvironmentOrTheAdmin(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "no action",
		},
		{
			name: "init",
			args: []string{"init"},
		},
		{
			name: "issue",
			args: []string{"issue"},
		},
		{
			name: "issue after another flag",
			args: []string{"issue", "--stdout"},
		},
		{
			name: "revoke",
			args: []string{"revoke"},
		},
		{
			name: "revoke after the id",
			args: []string{"revoke", revokedID},
		},
		{
			name: "list",
			args: []string{"list"},
		},
	}
	for _, tt := range tests {
		for _, help := range []string{"-h", "--help"} {
			t.Run(tt.name+" "+help, func(t *testing.T) {
				bypassed := processStderr(t)
				request, err := Parse(append(slices.Clone(tt.args), help), &Env{})
				if err != nil {
					t.Fatalf("Parse: %v", err)
				}
				var stdout, stderr bytes.Buffer

				code, refused := Run(t.Context(), &request, &Config{
					Stdout: &stdout,
					Stderr: &stderr,
				})

				difftest.Assert(t, "code and output", commandRun{
					Stdout: wantUsage + "\n",
				}, commandRun{
					Code:    code,
					Stdout:  stdout.String(),
					Stderr:  stderr.String(),
					Refusal: difftest.ErrText(refused),
				})
				written, err := os.ReadFile(bypassed.Name())
				if err != nil {
					t.Fatalf("read the stderr of the process: %v", err)
				}
				difftest.Assert(t, "written past the output of the command", "", string(written))
			})
		}
	}
}

func TestEveryRefusalOfTheCommandLineIsAConfigRefusal(t *testing.T) {
	tests := []struct {
		name    string
		args    parseArgs
		wantErr error
	}{
		{
			name: "no action",
			args: parseArgs{
				Command: []string{"rotate"},
			},
			wantErr: cliusage.Error(Usage()),
		},
		{
			name: "two outputs",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--output-file", tokenFileName},
			},
			wantErr: errTwoOutputs,
		},
		{
			name: "no output off a terminal",
			args: parseArgs{
				Command: []string{"issue"},
			},
			wantErr: errNoOutput,
		},
		{
			name: "a stdout file others read",
			args: parseArgs{
				Command:    []string{"issue", "--stdout"},
				StdoutMode: worldReadable,
			},
			wantErr: errSharedStdout,
		},
		{
			name: "a flagged tenant the record refuses",
			args: parseArgs{
				Command: []string{"issue", "--stdout", "--tenant", rejectedTenant},
			},
			wantErr: errRejected,
		},
		{
			name: "a malformed token id",
			args: parseArgs{
				Command: []string{"revoke", "NOT-AN-ID"},
			},
			wantErr: credential.ErrMalformed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse(tt.args.Command, parseEnv(t, &tt.args))

			difftest.Assert(t, "the refusal and its exit code", []any{true, rolestack.ExitConfig}, []any{
				errors.Is(err, tt.wantErr),
				rolestack.RefusalCode(err),
			})
		})
	}
}

func TestAStdoutThatCannotBeStattedIsARuntimeFailure(t *testing.T) {
	args := parseArgs{
		Command: []string{"issue", "--stdout"},
	}
	env := parseEnv(t, &args)
	closed, err := os.Open(env.Terminal.Name())
	if err != nil {
		t.Fatalf("open stdout: %v", err)
	}
	if err := closed.Close(); err != nil {
		t.Fatalf("close stdout: %v", err)
	}
	env.Terminal = closed
	_, err = Parse(args.Command, env)
	want := []any{
		rolestack.ExitFailure,
		"stat stdout: stat " + closed.Name() + ": file already closed",
	}
	difftest.Assert(t, "refusal", want, []any{
		rolestack.RefusalCode(err),
		difftest.ErrText(err),
	})
}
