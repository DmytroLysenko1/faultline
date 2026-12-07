package main

import (
	"bytes"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun/tokensruntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	actionInit    = "init"
	actionIssue   = "issue"
	actionRevoke  = "revoke"
	actionList    = "list"
	failurePrefix = "faultline tokens: "
	tokensUsage   = "usage: faultline tokens init | issue [--tenant <tenant>] (--output-file <path> | --stdout) | " +
		"revoke <id> | list"
	tokenFileName      = "token"
	ownerOnly          = fs.FileMode(0o600)
	visibleOnIngesters = 22*time.Second + time.Second
	exportPoll         = 250 * time.Millisecond
	tokenPurgePrefix   = "$JS.API.STREAM.PURGE." + tokenStream
	shownAndRevoked    = "issued ingest token could not be shown and was revoked"
	secondTokenID      = "secondtoken2"
)

type tokensRun struct {
	Code   int
	Stdout string
	Stderr string
}

func tokensEnvironment(t *testing.T, url string) map[string]string {
	t.Helper()
	return withIdentity(t, map[string]string{
		envNATSURL: url,
	}, rights.TokensName)
}

func capturedStdout(t *testing.T) *os.File {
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
	return file
}

func contentsOf(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	return string(data)
}

func tokensWith(t *testing.T, values map[string]string, stdout *os.File, args ...string) tokensRun {
	t.Helper()
	return tokensHosted(t, podHostname, values, stdout, args...)
}

func tokensPodHostname() (string, error) {
	return instanceOf(rights.TokensName), nil
}

func tokensHosted(
	t *testing.T,
	hostname func() (string, error),
	values map[string]string,
	stdout *os.File,
	args ...string,
) tokensRun {
	t.Helper()
	var stderr bytes.Buffer
	code := realMain(&process{
		Notify:   signaltest.NewNotify().Context,
		Args:     append([]string{commandTokens}, args...),
		Lookup:   environment(values),
		Stdout:   stdout,
		Stderr:   &stderr,
		Hostname: hostname,
	})
	return tokensRun{
		Code:   code,
		Stdout: contentsOf(t, stdout.Name()),
		Stderr: stderr.String(),
	}
}

func tokensOn(t *testing.T, url string, args ...string) tokensRun {
	t.Helper()
	return tokensWith(t, tokensEnvironment(t, url), capturedStdout(t), args...)
}

func shownToken(t *testing.T, stdout string) credential.IngestToken {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("stdout holds %d lines, want the token alone: %q", len(lines), stdout)
	}
	token, err := credential.Parse(lines[0])
	if err != nil {
		t.Fatalf("stdout %q is not a token: %v", stdout, err)
	}
	return token
}

func secretOf(token credential.IngestToken) string {
	return credential.Reveal(token)[len(credential.Prefix)+credential.IDLength+1:]
}

func TestIssueTakesItsTenantFromTheEnvironment(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "no flag takes TENANT",
			args: []string{
				actionIssue,
				"--stdout",
			},
			want: "orders",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startNATS(t, singleNATSNode)
			values := tokensEnvironment(t, cluster.URLs()[0])
			values[envTenant] = "orders"

			run := tokensWith(t, values, capturedStdout(t), tt.args...)

			grants := tokensruntest.BucketGrants(t, cluster.URLs()[0])
			if run.Code != exitOK || len(grants) != 1 {
				t.Fatalf("code %d, grants %v, stderr %s", run.Code, grants, run.Stderr)
			}
			difftest.Assert(t, "tenant of the grant", tt.want, grants[0].Tenant)
		})
	}
}

func TestTokensRefusesItsArgumentsWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "no action",
			want: usage() + "\n",
		},
		{
			name: "an unknown action",
			args: []string{
				"rotate",
			},
			want: tokensUsage + "\n",
		},
		{
			name: "revoke of a malformed id",
			args: []string{
				actionRevoke,
				"NOT-AN-ID",
			},
			want: "revoke \"NOT-AN-ID\": malformed ingest token\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := tokensOn(t, natsjstest.RefusedURL(t), tt.args...)

			difftest.Assert(t, "refusal", tokensRun{
				Code:   exitConfig,
				Stderr: tt.want,
			}, run)
		})
	}
}

func TestTokensNeedNATSConfig(t *testing.T) {
	run := tokensWith(t, withIdentity(t, map[string]string{}, rights.TokensName), capturedStdout(t), actionList)

	difftest.Assert(t, "refusal", tokensRun{
		Code:   exitConfig,
		Stderr: "NATS_URL: required\n",
	}, run)
}

func TestIssueToAPipeWithStdoutFlagKeepsTheToken(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe: %v", err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	var stderr bytes.Buffer

	code := realMain(&process{
		Notify: signaltest.NewNotify().Context,
		Args: []string{
			commandTokens,
			actionIssue,
			"--stdout",
		},
		Lookup:   environment(tokensEnvironment(t, cluster.URLs()[0])),
		Stdout:   writer,
		Stderr:   &stderr,
		Hostname: podHostname,
	})
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	piped, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read the pipe: %v", err)
	}

	token := shownToken(t, string(piped))
	difftest.Assert(t, "code and stored ids", []any{exitOK, []credential.ID{token.ID}}, []any{
		code,
		tokensruntest.GrantIDs(tokensruntest.BucketGrants(t, cluster.URLs()[0])),
	})
}

func TestIssueSurvivesAClosedPipe(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close reader: %v", err)
	}
	command := exec.CommandContext(t.Context(), os.Args[0], commandTokens, actionIssue, "--stdout")
	command.Env = append(os.Environ(), reexecFlag+"=1", envNATSURL+"="+cluster.URLs()[0])
	command.Env = append(command.Env, identityEnv(t, rights.TokensName)...)
	command.Stdout = writer
	var stderr bytes.Buffer
	command.Stderr = &stderr

	runErr := command.Run()
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	status, _ := command.ProcessState.Sys().(syscall.WaitStatus)
	if status.Signaled() {
		t.Fatalf("the command died of %v (%v); stderr %s", status.Signal(), runErr, stderr.String())
	}
	difftest.Assert(t, "code, revoked token and grants left", []any{exitFailure, true, 0}, []any{
		command.ProcessState.ExitCode(),
		strings.Contains(stderr.String(), shownAndRevoked),
		len(tokensruntest.BucketGrants(t, cluster.URLs()[0])),
	})
}

func TestIssuedTokenIsAcceptedAndRevokedOneIsNot(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	url := cluster.URLs()[0]
	ensureStreams(t, url)
	first := shownToken(t, tokensOn(t, url, actionIssue, "--stdout").Stdout)
	logs := &logtest.Buffer{}
	setup, _, otlpAddress := ingesterOn(t, cluster.URLs())
	var wired, quick tokens.DirectoryOptions
	notify, done, life := tunedIngester(t, setup, logs, func(directory *tokensunit.Guard) {
		wired = directory.Options
		quickDirectory(directory)
		quick = directory.Options
	})
	difftest.Assert(t, "the wired directory shows a token change within visibleOnIngesters", true,
		visibleAfter(wired) <= visibleOnIngesters)
	waittest.Eventually(t, "serving", life.Served)
	firstCode := exportOnce(t, otlpAddress, otlptest.WithToken(credential.Reveal(first)))

	second := shownToken(t, tokensOn(t, url, actionIssue, "--stdout").Stdout)
	issuedAt := time.Now()
	waittest.EventuallyEvery(
		t,
		"the new token accepted",
		visibleAfter(quick),
		exportPoll,
		accepts(t, otlpAddress, second, codes.OK),
	)
	acceptedAfter := time.Since(issuedAt)
	revoked := tokensOn(t, url, actionRevoke, string(first.ID))
	revokedAt := time.Now()
	waittest.EventuallyEvery(
		t,
		"the revoked token refused",
		visibleAfter(quick),
		exportPoll,
		accepts(t, otlpAddress, first, codes.Unauthenticated),
	)
	refusedAfter := time.Since(revokedAt)
	secondCode := exportOnce(t, otlpAddress, otlptest.WithToken(credential.Reveal(second)))

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "first token, revoke code, second token", []any{codes.OK, exitOK, codes.OK}, []any{
		firstCode,
		revoked.Code,
		secondCode,
	})
	t.Logf("accepted after %s, refused after %s", acceptedAfter, refusedAfter)
}

func visibleAfter(options tokens.DirectoryOptions) time.Duration {
	return options.ReloadInterval + options.CheckTime + options.RereadTime + time.Second
}

func accepts(t *testing.T, address string, token credential.IngestToken, want codes.Code) func() bool {
	t.Helper()
	return func() bool {
		return exportOnce(t, address, otlptest.WithToken(credential.Reveal(token))) == want
	}
}

var tokenShape = regexp.MustCompile(`flt_[a-z2-7]{12}_[A-Za-z0-9_-]{43}`)

func tamperedSecret(t *testing.T, token credential.IngestToken) string {
	t.Helper()
	raw := credential.Reveal(token)
	at := len(credential.Prefix) + credential.IDLength + 1
	replacement := "A"
	if raw[at:at+1] == replacement {
		replacement = "B"
	}
	return raw[:at] + replacement + raw[at+1:]
}

func TestTheTokenNeverAppearsInLogsErrorsOrStats(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	url := cluster.URLs()[0]
	ensureStreams(t, url)
	issued := tokensOn(t, url, actionIssue, "--stdout")
	token := shownToken(t, issued.Stdout)
	secret := secretOf(token)
	logs := &logtest.Buffer{}
	setup, _, otlpAddress := ingesterOn(t, cluster.URLs())
	notify, done, life := launchIngester(t, setup, logs)
	waittest.Eventually(t, "serving", life.Served)
	codesSeen := []codes.Code{
		exportOnce(t, otlpAddress, otlptest.WithToken(credential.Reveal(token))),
		exportOnce(t, otlpAddress, otlptest.WithToken(tamperedSecret(t, token))),
	}
	path := filepath.Join(t.TempDir(), tokenFileName)
	if err := os.WriteFile(path, []byte("taken\n"), ownerOnly); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	refused := tokensOn(t, url, actionIssue, "--output-file", path)
	listed := tokensOn(t, url, actionList)
	revoked := tokensOn(t, url, actionRevoke, string(token.ID))
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)

	difftest.Assert(t, "accepted, then refused with a wrong secret", []codes.Code{codes.OK, codes.Unauthenticated}, codesSeen)
	difftest.Assert(t, "the one show", []any{1, 1}, []any{
		strings.Count(issued.Stdout, secret),
		len(tokenShape.FindAllString(issued.Stdout, -1)),
	})
	outputs := map[string]string{
		"issue stderr":        issued.Stderr,
		"failed issue stdout": refused.Stdout,
		"failed issue stderr": refused.Stderr,
		"list stdout":         listed.Stdout,
		"list stderr":         listed.Stderr,
		"revoke stderr":       revoked.Stderr,
		"ingester logs":       logs.String(),
	}
	for name, output := range outputs {
		if strings.Contains(output, secret) || tokenShape.MatchString(output) {
			t.Errorf("%s carries a token: %s", name, output)
		}
	}
	rejected := logs.Event(t, "otlp.auth.rejected")
	want := []any{
		string(token.ID),
		exitConfig,
	}
	difftest.Assert(t, "the rejection names the id, the refused issue exits as a config refusal", want, []any{
		rejected["token_id"],
		refused.Code,
	})
}

func TestTheTokensPodNeedsOnlyTheURLAndTheCreds(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	url := cluster.URLs()[0]
	values := map[string]string{
		envNATSURL:       url,
		envNATSCredsFile: natsjstest.WriteCreds(t),
	}

	created := tokensHosted(t, tokensPodHostname, values, capturedStdout(t), actionInit)
	issued := tokensHosted(t, tokensPodHostname, values, capturedStdout(t), actionIssue, "--tenant", "default", "--stdout")
	listed := tokensHosted(t, tokensPodHostname, values, capturedStdout(t), actionList)
	config, _ := natsjstest.StreamInfo(t, url, tokenStream)
	grants := tokensruntest.BucketGrants(t, url)

	difftest.Assert(t, "codes, init, replicas and the tenant", []any{
		exitOK,
		"token bucket ready, grants: 0\n",
		exitOK,
		exitOK,
		1,
		[]string{"default"},
	}, []any{
		created.Code,
		created.Stderr,
		issued.Code,
		listed.Code,
		config.Config.Replicas,
		[]string{grants[0].Tenant},
	})
}

func TestIssueRefusesAnEnvironmentTenantTheRecordsCannotCarryNamingItsVariable(t *testing.T) {
	values := tokensEnvironment(t, natsjstest.RefusedURL(t))
	values[envTenant] = brokenTenant

	run := tokensWith(t, values, capturedStdout(t), actionIssue, "--stdout")

	difftest.Assert(t, "refusal", tokensRun{
		Code:   exitConfig,
		Stderr: "TENANT: journal record tenant invalid: \"not a tenant!\" is not a DNS label of at most 63 bytes\n",
	}, run)
}

func TestIssueRefusesAnEmptyVariableItReadsWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "an empty tenant",
			args: envTenant,
			want: "TENANT: empty value, unset the variable to use the default\n",
		},
		{
			name: "an empty stream replica count",
			args: envStreamReplicas,
			want: "STREAM_REPLICAS: empty value, unset the variable to use the default\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := tokensEnvironment(t, natsjstest.RefusedURL(t))
			values[tt.args] = ""

			run := tokensWith(t, values, capturedStdout(t), actionIssue, "--stdout")

			difftest.Assert(t, "refusal", tokensRun{
				Code:   exitConfig,
				Stderr: tt.want,
			}, run)
		})
	}
}

func TestIssueToAnOutputFileExitsByWhetherTheOperatorCanFixIt(t *testing.T) {
	tests := []struct {
		name string
		args string
		want func(path string) tokensRun
	}{
		{
			name: "an existing file",
			args: tokenFileName,
			want: func(path string) tokensRun {
				return tokensRun{
					Code:   exitConfig,
					Stderr: "create " + path + ": open " + path + ": file exists; remove " + path + " if it is empty\n",
				}
			},
		},
		{
			name: "a missing directory",
			args: filepath.Join("missing", tokenFileName),
			want: func(path string) tokensRun {
				return tokensRun{
					Code:   exitFailure,
					Stderr: "create " + path + ": open " + path + ": no such file or directory\n",
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			if err := os.WriteFile(filepath.Join(directory, tokenFileName), []byte("taken\n"), ownerOnly); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			path := filepath.Join(directory, tt.args)

			run := tokensOn(t, natsjstest.RefusedURL(t), actionIssue, "--output-file", path)

			difftest.Assert(t, "refusal", tt.want(path), run)
		})
	}
}

func TestIssueToAStdoutItCannotStatExitsWithOne(t *testing.T) {
	stdout, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	if err := stdout.Close(); err != nil {
		t.Fatalf("close stdout: %v", err)
	}

	run := tokensWith(t, tokensEnvironment(t, natsjstest.RefusedURL(t)), stdout, actionIssue, "--stdout")

	difftest.Assert(t, "failure", tokensRun{
		Code:   exitFailure,
		Stderr: "stat stdout: stat " + os.DevNull + ": file already closed\n",
	}, run)
}
