package tokenscli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	adminReport    = "token bucket ready, grants: 0"
	adminNote      = "admin note"
	listNote       = "list note"
	refusedPrefix  = "refused: "
	firstListedID  = credential.ID("firsttoken01")
	secondListedID = credential.ID("secondtoken2")
)

var (
	errAdmin  = errors.New("bucket refused")
	listedAt  = time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
	listedTab = "\t" + tenanttest.Tenant + "\t2026-11-01T00:00:00Z\n"
)

type scriptedAdmin struct {
	token    credential.IngestToken
	grants   []credential.Grant
	listNote string
	err      error
	calls    []string
}

func (a *scriptedAdmin) Init(_ context.Context, replicas int) (string, error) {
	a.calls = append(a.calls, "init "+strconv.Itoa(replicas))
	return adminReport, a.err
}

func (a *scriptedAdmin) Issue(ctx context.Context, out tokenadmin.Output, replicas int, tenant string) (string, error) {
	a.calls = append(a.calls, "issue "+strconv.Itoa(replicas)+" "+tenant)
	if a.err != nil {
		return "", a.err
	}
	if err := out.Announce(ctx, a.token.ID, tenant); err != nil {
		return "", err
	}
	return adminNote, out.Show(ctx, a.token)
}

func (a *scriptedAdmin) Revoke(_ context.Context, _ tokenadmin.Output, id credential.ID) (string, error) {
	a.calls = append(a.calls, "revoke "+string(id))
	return adminNote, a.err
}

func (a *scriptedAdmin) List(context.Context, tokenadmin.Output) ([]credential.Grant, string, error) {
	a.calls = append(a.calls, "list")
	return a.grants, a.listNote, a.err
}

type recordedRefusal struct {
	causes []error
}

func (r *recordedRefusal) Refuse(_ context.Context, err error) (rolestack.ExitCode, error) {
	r.causes = append(r.causes, err)
	return rolestack.ExitFailure, errors.New(refusedPrefix + err.Error())
}

type commandRun struct {
	Calls   []string
	Code    rolestack.ExitCode
	Stdout  string
	Stderr  string
	Refusal string
}

func runCommand(t *testing.T, admin *scriptedAdmin, args ...string) commandRun {
	t.Helper()
	request, err := Parse(args, parseEnv(t, &parseArgs{}))
	if err != nil {
		t.Fatalf("Parse %v: %v", args, err)
	}
	var stdout, stderr bytes.Buffer
	refusal := &recordedRefusal{}
	code, refused := Run(t.Context(), &request, &Config{
		Stdout:  &stdout,
		Stderr:  &stderr,
		Admin:   admin,
		Refusal: refusal,
	})
	for _, cause := range refusal.causes {
		if !errors.Is(cause, admin.err) {
			t.Errorf("refused %v, want the admin's %v", cause, admin.err)
		}
	}
	return commandRun{
		Calls:   admin.calls,
		Code:    code,
		Stdout:  stdout.String(),
		Stderr:  stderr.String(),
		Refusal: difftest.ErrText(refused),
	}
}

func TestEachActionPrintsWhatTheAdminReports(t *testing.T) {
	token := testToken(t)
	tests := []struct {
		name string
		args []string
		want commandRun
	}{
		{
			name: "init",
			args: []string{"init"},
			want: commandRun{
				Calls: []string{
					"init 1",
				},
				Stderr: adminReport + "\n",
			},
		},
		{
			name: "issue",
			args: []string{"issue", "--stdout", "--tenant", tenanttest.Tenant},
			want: commandRun{
				Calls: []string{
					"issue 1 " + tenanttest.Tenant,
				},
				Stdout: shownTestToken(t),
				Stderr: "issuing ingest token " + string(token.ID) + " for tenant " + tenanttest.Tenant + "\n" + adminNote + "\n",
			},
		},
		{
			name: "revoke",
			args: []string{"revoke", revokedID},
			want: commandRun{
				Calls: []string{
					"revoke " + revokedID,
				},
				Stderr: adminNote + "\n",
			},
		},
		{
			name: "list",
			args: []string{"list"},
			want: commandRun{
				Calls: []string{
					"list",
				},
				Stdout: string(firstListedID) + listedTab + string(secondListedID) + listedTab,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			admin := &scriptedAdmin{
				token: token,
				grants: []credential.Grant{
					{
						ID:       firstListedID,
						Tenant:   tenanttest.Tenant,
						IssuedAt: listedAt,
					},
					{
						ID:       secondListedID,
						Tenant:   tenanttest.Tenant,
						IssuedAt: listedAt,
					},
				},
			}

			got := runCommand(t, admin, tt.args...)

			difftest.Assert(t, "calls, code and output", tt.want, got)
		})
	}
}

func TestAListWithANoteKeepsStdoutAndPrintsTheNoteOnStderr(t *testing.T) {
	admin := &scriptedAdmin{
		grants: []credential.Grant{
			{
				ID:       firstListedID,
				Tenant:   tenanttest.Tenant,
				IssuedAt: listedAt,
			},
		},
		listNote: listNote,
	}

	got := runCommand(t, admin, "list")

	difftest.Assert(t, "calls, code and output", commandRun{
		Calls: []string{
			"list",
		},
		Stdout: string(firstListedID) + listedTab,
		Stderr: listNote + "\n",
	}, got)
}

func TestAnActionThatCannotWriteItsResultFails(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		admin scriptedAdmin
		want  string
	}{
		{
			name: "help",
			args: []string{"-h"},
			want: "refused: usage on stdout: io: read/write on closed pipe",
		},
		{
			name: "init",
			args: []string{"init"},
			want: "refused: write to stderr: io: read/write on closed pipe",
		},
		{
			name: "issue",
			args: []string{"issue", "--stdout"},
			admin: scriptedAdmin{
				token: testToken(t),
			},
			want: "refused: announce on stderr: io: read/write on closed pipe",
		},
		{
			name: "revoke",
			args: []string{"revoke", revokedID},
			want: "refused: write to stderr: io: read/write on closed pipe",
		},
		{
			name: "list",
			args: []string{"list"},
			admin: scriptedAdmin{
				grants: []credential.Grant{
					{
						ID:       firstListedID,
						Tenant:   tenanttest.Tenant,
						IssuedAt: listedAt,
					},
				},
			},
			want: "refused: list on stdout: io: read/write on closed pipe",
		},
		{
			name: "the note of a list",
			args: []string{"list"},
			admin: scriptedAdmin{
				listNote: listNote,
			},
			want: "refused: write to stderr: io: read/write on closed pipe",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader, closed := io.Pipe()
			if err := reader.Close(); err != nil {
				t.Fatalf("close reader: %v", err)
			}
			request, err := Parse(tt.args, parseEnv(t, &parseArgs{}))
			if err != nil {
				t.Fatalf("Parse %v: %v", tt.args, err)
			}

			code, refused := Run(t.Context(), &request, &Config{
				Stdout:  closed,
				Stderr:  closed,
				Admin:   &tt.admin,
				Refusal: &recordedRefusal{},
			})

			difftest.Assert(t, "code and refusal", []any{rolestack.ExitFailure, tt.want}, []any{code, difftest.ErrText(refused)})
		})
	}
}

func TestARefusedActionPrintsOnlyTheRefusalAndLeavesNoTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "init",
			args: []string{"init"},
			want: "init 1",
		},
		{
			name: "issue to a file",
			args: []string{"issue", "--output-file", path},
			want: "issue 1 " + envTenant,
		},
		{
			name: "revoke",
			args: []string{"revoke", revokedID},
			want: "revoke " + revokedID,
		},
		{
			name: "list",
			args: []string{"list"},
			want: "list",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			admin := &scriptedAdmin{
				token: testToken(t),
				err:   errAdmin,
			}

			got := runCommand(t, admin, tt.args...)

			_, statErr := os.Stat(path)
			difftest.Assert(t, "calls, code, output, refusal and no file", []any{
				commandRun{
					Calls: []string{
						tt.want,
					},
					Code:    rolestack.ExitFailure,
					Refusal: refusedPrefix + errAdmin.Error(),
				},
				true,
			}, []any{
				got,
				errors.Is(statErr, fs.ErrNotExist),
			})
		})
	}
}
