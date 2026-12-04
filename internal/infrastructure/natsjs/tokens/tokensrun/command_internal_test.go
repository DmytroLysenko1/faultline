package tokensrun

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
)

const (
	singleNode      = 1
	driftedMaxAge   = time.Hour
	purgePrefix     = "$JS.API.STREAM.PURGE." + tokens.StreamName
	issuedAtText    = "2026-11-01T00:00:00Z"
	runbookHint     = "\nfollow the runbook Tokens / recreate the bucket"
	initHint        = "\nrun faultline tokens init to create the token bucket"
	connectRefusal  = "faultline tokens: connect to NATS: "
	acceptedWithin  = "every ingester accepts it within 22s while NATS is reachable; switch clients after 30s"
	refusedWithin   = "every ingester refuses it within 22s while NATS is reachable"
	unknownRevoke   = ": unknown or already revoked ingest token id\ncheck faultline tokens list"
	absentAfterLoss = " is absent: revoked just now or never existed; check faultline tokens list\n"
)

var issuedAt = time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)

type ran struct {
	Code    rolestack.ExitCode
	Stdout  string
	Stderr  string
	Refusal string
}

type storedGrant struct {
	ID       credential.ID
	Tenant   string
	IssuedAt time.Time
}

func runTokens(t *testing.T, url string, args ...string) ran {
	t.Helper()
	request, err := Parse(args, parseEnv(t, &parseArgs{}, rightstest.ConnOptions(t, rights.TokensName, url)))
	if err != nil {
		t.Fatalf("Parse %v: %v", args, err)
	}
	var stdout, stderr bytes.Buffer
	code, refusal := Run(t.Context(), &request, &Config{
		Stdout: &stdout,
		Stderr: &stderr,
		Clock: clocktest.Fixed{
			At: issuedAt,
		},
		Random: rand.Reader,
	})
	return ran{
		Code:    code,
		Stdout:  stdout.String(),
		Stderr:  stderr.String(),
		Refusal: refusalText(refusal),
	}
}

func shownID(t *testing.T, shown string) credential.ID {
	t.Helper()
	token, err := credential.Parse(strings.TrimSuffix(shown, "\n"))
	if err != nil {
		t.Fatalf("%q is not a token: %v", shown, err)
	}
	return token.ID
}

func bucketGrants(t *testing.T, url string) []storedGrant {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.TokensName, url))
	store, err := tokens.OpenStore(t.Context(), conn)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	grants, err := store.List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	stored := make([]storedGrant, 0, len(grants))
	for index := range grants {
		stored = append(stored, storedGrant{
			ID:       grants[index].ID,
			Tenant:   grants[index].Tenant,
			IssuedAt: grants[index].IssuedAt.UTC(),
		})
	}
	return stored
}

func bucketConfig(t *testing.T, url string) jetstream.StreamConfig {
	t.Helper()
	info, found := natsjstest.StreamInfo(t, url, tokens.StreamName)
	if !found {
		t.Fatalf("stream %s is missing", tokens.StreamName)
	}
	return info.Config
}

func driftBucket(t *testing.T, url string) {
	t.Helper()
	natsjstest.EditStream(t, url, tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.MaxAge = driftedMaxAge
	})
}

func mustRun(t *testing.T, url string, args ...string) ran {
	t.Helper()
	got := runTokens(t, url, args...)
	if got.Code != rolestack.ExitOK {
		t.Fatalf("%v = %d: %s", args, got.Code, got.Refusal)
	}
	return got
}

func TestInitCreatesTheBucketAndASecondInitRepairsItsDriftKeepingTheOperatorsFields(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]

	created := runTokens(t, url, "init")
	mustRun(t, url, "issue", "--stdout")
	driftBucket(t, url)
	natsjstest.EditStream(t, url, tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.Compression = jetstream.S2Compression
	})
	repaired := runTokens(t, url, "init")
	config := bucketConfig(t, url)

	difftest.Assert(t, "init on nothing, init on a drifted bucket", []ran{
		{
			Code:   rolestack.ExitOK,
			Stderr: "token bucket ready, grants: 0\n",
		},
		{
			Code:   rolestack.ExitOK,
			Stderr: "token bucket ready, grants: 1; kept as found: Compression\n",
		},
	}, []ran{created, repaired})
	difftest.Assert(t, "max age and compression after init", []any{time.Duration(0), jetstream.S2Compression}, []any{
		config.MaxAge,
		config.Compression,
	})
}

func TestIssueShowsTheTokenOnceAndListPrintsEveryGrant(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]

	issued := runTokens(t, url, "issue", "--stdout", "--tenant", flaggedTenant)
	issuedID := shownID(t, issued.Stdout)
	second := mustRun(t, url, "issue", "--stdout")
	secondID := shownID(t, second.Stdout)
	listed := runTokens(t, url, "list")

	rows := []string{
		string(issuedID) + "\t" + flaggedTenant + "\t" + issuedAtText + "\n",
		string(secondID) + "\t" + envTenant + "\t" + issuedAtText + "\n",
	}
	slices.Sort(rows)
	difftest.Assert(t, "issue stderr and the list", []ran{
		{
			Code:   rolestack.ExitOK,
			Stdout: issued.Stdout,
			Stderr: "issuing ingest token " + string(issuedID) + " for tenant shop\n" +
				"ingest token " + string(issuedID) + " for tenant shop is stored; " + acceptedWithin + "\n",
		},
		{
			Code:   rolestack.ExitOK,
			Stdout: strings.Join(rows, ""),
		},
	}, []ran{issued, listed})
	grants := bucketGrants(t, url)
	slices.SortFunc(grants, func(a, b storedGrant) int {
		return strings.Compare(string(a.ID), string(b.ID))
	})
	want := []storedGrant{
		{
			ID:       issuedID,
			Tenant:   flaggedTenant,
			IssuedAt: issuedAt,
		},
		{
			ID:       secondID,
			Tenant:   envTenant,
			IssuedAt: issuedAt,
		},
	}
	slices.SortFunc(want, func(a, b storedGrant) int {
		return strings.Compare(string(a.ID), string(b.ID))
	})
	difftest.Assert(t, "stored grants", want, grants)
}

func TestIssueWritesTheTokenOnlyToTheOutputFileAndNeverOverwritesIt(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	path := filepath.Join(t.TempDir(), tokenFileName)

	first := runTokens(t, url, "issue", "--output-file", path)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	id := shownID(t, string(written))
	second := runTokens(t, url, "issue", "--output-file", path)
	kept, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	difftest.Assert(t, "first issue, second issue, mode, file and grants", []any{
		rolestack.ExitOK,
		"",
		rolestack.ExitConfig,
		"",
		true,
		ownerOnly,
		string(written),
		[]credential.ID{id},
	}, []any{
		first.Code,
		first.Stdout,
		second.Code,
		second.Stdout,
		strings.HasPrefix(second.Refusal, "create "+path+": "),
		info.Mode().Perm(),
		string(kept),
		grantIDs(bucketGrants(t, url)),
	})
}

func grantIDs(grants []storedGrant) []credential.ID {
	ids := make([]credential.ID, 0, len(grants))
	for index := range grants {
		ids = append(ids, grants[index].ID)
	}
	return ids
}

func TestRevokeExplainsEachOutcome(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	revoked := shownID(t, mustRun(t, url, "issue", "--stdout").Stdout)
	lost := shownID(t, mustRun(t, url, "issue", "--stdout").Stdout)

	first := runTokens(t, url, "revoke", string(revoked))
	again := runTokens(t, url, "revoke", string(revoked))
	proxy.Intercept(natsjstest.OnceOn(purgePrefix, natsjstest.LoseReply))
	absent := runTokens(t, proxy.URL(), "revoke", string(lost))

	difftest.Assert(t, "revoked, nothing to revoke, absent after a lost reply", []ran{
		{
			Code:   rolestack.ExitOK,
			Stderr: "ingest token " + string(revoked) + " revoked; " + refusedWithin + "\n",
		},
		{
			Code:    rolestack.ExitFailure,
			Refusal: "faultline tokens: revoke ingest token " + string(revoked) + unknownRevoke,
		},
		{
			Code:   rolestack.ExitOK,
			Stderr: "ingest token " + string(lost) + absentAfterLoss,
		},
	}, []ran{first, again, absent})
	difftest.Assert(t, "grants left", []storedGrant{}, bucketGrants(t, url))
}

func TestTheBucketRefusalsNameTheirNextStep(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    string
		wantErr error
	}{
		{
			name:    "list without a bucket",
			args:    []string{"list"},
			want:    initHint,
			wantErr: tokens.ErrBucketMissing,
		},
		{
			name:    "revoke without a bucket",
			args:    []string{"revoke", revokedID},
			want:    initHint,
			wantErr: tokens.ErrBucketMissing,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]

			got := runTokens(t, url, tt.args...)

			_, created := natsjstest.StreamInfo(t, url, tokens.StreamName)
			difftest.Assert(t, "code, hint and no bucket", []any{rolestack.ExitFailure, true, false}, []any{
				got.Code,
				strings.HasSuffix(got.Refusal, tt.want),
				created,
			})
		})
	}
}

func TestInitSendsAnIrreversibleBucketToTheRunbook(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	mustRun(t, url, "init")
	natsjstest.EditStream(t, url, tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.DenyPurge = true
	})

	got := runTokens(t, url, "init")

	difftest.Assert(t, "code, hint and the kept deny purge", []any{rolestack.ExitFailure, true, true}, []any{
		got.Code,
		strings.HasSuffix(got.Refusal, runbookHint),
		bucketConfig(t, url).DenyPurge,
	})
}

func TestIssueNeverRepairsADriftedBucketAndLeavesNoOutputFile(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "to stdout",
			args: []string{"issue", "--stdout"},
		},
		{
			name: "to a file",
			args: []string{"issue", "--output-file"},
			want: tokenFileName,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			mustRun(t, url, "init")
			driftBucket(t, url)
			path := filepath.Join(t.TempDir(), tt.want)
			args := tt.args
			if tt.want != "" {
				args = append(slices.Clone(tt.args), path)
			}

			got := runTokens(t, url, args...)

			_, statErr := os.Stat(path)
			difftest.Assert(t, "code, stdout, hint, max age, grants and the file", []any{
				rolestack.ExitFailure,
				"",
				true,
				driftedMaxAge,
				0,
				tt.want != "",
			}, []any{
				got.Code,
				got.Stdout,
				strings.HasSuffix(got.Refusal, "\n"+tokens.Hint(tokens.ErrBucketDrift)),
				bucketConfig(t, url).MaxAge,
				len(bucketGrants(t, url)),
				errors.Is(statErr, fs.ErrNotExist),
			})
		})
	}
}

func TestACommandThatCannotReachNATSFailsAndCreatesNoFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)

	got := runTokens(t, natsjstest.RefusedURL(t), "issue", "--output-file", path)

	_, statErr := os.Stat(path)
	difftest.Assert(t, "code, refusal and no file", []any{rolestack.ExitFailure, true, true}, []any{
		got.Code,
		strings.HasPrefix(got.Refusal, connectRefusal),
		errors.Is(statErr, fs.ErrNotExist),
	})
}
