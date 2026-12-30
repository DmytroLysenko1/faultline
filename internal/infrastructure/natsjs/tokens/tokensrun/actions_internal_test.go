package tokensrun

import (
	"bytes"
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun/tokensruntest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	singleNode      = 1
	oneReplica      = 1
	defaultTenant   = "orders"
	unknownID       = credential.ID("secondtoken2")
	purgePrefix     = "$JS.API.STREAM.PURGE." + tokens.StreamName
	runbookHint     = "\nfollow the runbook Tokens / recreate the bucket"
	initHint        = "\nrun faultline tokens init to create the token bucket"
	connectRefusal  = "faultline tokens: connect to NATS: "
	acceptedWithin  = "every ingester accepts it within 22s while NATS is reachable; switch clients after 30s"
	refusedWithin   = "every ingester refuses it within 22s while NATS is reachable"
	unknownRevoke   = ": unknown or already revoked ingest token id\ncheck faultline tokens list"
	absentAfterLoss = " is absent: revoked just now or never existed; check faultline tokens list"
)

var issuedAt = time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)

type shownTokens struct {
	Announced []string
	Shown     []credential.ID
}

func (s *shownTokens) Announce(_ context.Context, id credential.ID, tenant string) error {
	s.Announced = append(s.Announced, string(id)+" "+tenant)
	return nil
}

func (s *shownTokens) Show(_ context.Context, token credential.IngestToken) error {
	s.Shown = append(s.Shown, token.ID)
	return nil
}

type outcome struct {
	Text    string
	Code    rolestack.ExitCode
	Refusal string
	Notes   string
}

type storedGrant struct {
	ID       credential.ID
	Tenant   string
	IssuedAt time.Time
}

type bench struct {
	admin *Admin
	notes *bytes.Buffer
}

func newBench(t *testing.T, url string) *bench {
	t.Helper()
	notes := &bytes.Buffer{}
	return &bench{
		admin: &Admin{
			NATS:   natsunittest.Settings(t, rightstest.ConnOptions(t, rights.TokensName, url)),
			Random: rand.Reader,
			Clock: clocktest.Fixed{
				At: issuedAt,
			},
			Notes: notes,
		},
		notes: notes,
	}
}

func (b *bench) outcome(t *testing.T, text string, err error) outcome {
	t.Helper()
	got := outcome{
		Text:  text,
		Code:  rolestack.ExitOK,
		Notes: b.notes.String(),
	}
	b.notes.Reset()
	if err == nil {
		return got
	}
	code, refusal := b.admin.Refuse(t.Context(), err)
	got.Code = code
	got.Refusal = difftest.ErrText(refusal)
	return got
}

func (b *bench) issue(t *testing.T) credential.ID {
	t.Helper()
	out := &shownTokens{}
	if _, err := b.admin.Issue(t.Context(), out, oneReplica, defaultTenant); err != nil {
		t.Fatalf("Issue: %v", err)
	}
	return out.Shown[0]
}

func (b *bench) initialise(t *testing.T) {
	t.Helper()
	if _, err := b.admin.Init(t.Context(), oneReplica); err != nil {
		t.Fatalf("Init: %v", err)
	}
}

func bucketGrants(t *testing.T, url string) []storedGrant {
	t.Helper()
	return storedGrants(tokensruntest.BucketGrants(t, url))
}

func storedGrants(grants []credential.Grant) []storedGrant {
	stored := lo.Map(grants, func(grant credential.Grant, _ int) storedGrant {
		return storedGrant{
			ID:       grant.ID,
			Tenant:   grant.Tenant,
			IssuedAt: grant.IssuedAt.UTC(),
		}
	})
	slices.SortFunc(stored, func(a, b storedGrant) int {
		return strings.Compare(string(a.ID), string(b.ID))
	})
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

func TestInitCreatesTheBucketAndASecondInitRepairsItsDriftKeepingTheOperatorsFields(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)

	report, err := b.admin.Init(t.Context(), oneReplica)
	created := b.outcome(t, report, err)
	b.issue(t)
	natsjstest.DriftMaxAge(t, url, tokens.StreamName)
	natsjstest.EditStream(t, url, tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.Compression = jetstream.S2Compression
	})
	report, err = b.admin.Init(t.Context(), oneReplica)
	repaired := b.outcome(t, report, err)
	config := bucketConfig(t, url)

	difftest.Assert(t, "init on nothing, init on a drifted bucket", []outcome{
		{
			Text: "token bucket ready, grants: 0",
		},
		{
			Text: "token bucket ready, grants: 1; kept as found: Compression",
		},
	}, []outcome{created, repaired})
	difftest.Assert(t, "max age and compression after init", []any{time.Duration(0), jetstream.S2Compression}, []any{
		config.MaxAge,
		config.Compression,
	})
}

func TestIssueShowsTheTokenOnceAndListReadsEveryGrant(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)
	out := &shownTokens{}

	note, err := b.admin.Issue(t.Context(), out, oneReplica, tenanttest.Tenant)
	issued := b.outcome(t, note, err)
	second := b.issue(t)
	listed, note, err := b.admin.List(t.Context(), &shownTokens{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	id := out.Shown[0]
	difftest.Assert(t, "announced, shown and the note", []any{
		[]string{string(id) + " " + tenanttest.Tenant},
		[]credential.ID{id},
		outcome{
			Text: "ingest token " + string(id) + " for tenant " + tenanttest.Tenant + " is stored; " + acceptedWithin,
		},
	}, []any{out.Announced, out.Shown, issued})
	want := storedGrants([]credential.Grant{
		{
			ID:       id,
			Tenant:   tenanttest.Tenant,
			IssuedAt: issuedAt,
		},
		{
			ID:       second,
			Tenant:   defaultTenant,
			IssuedAt: issuedAt,
		},
	})
	difftest.Assert(t, "listed and stored grants, no note", []any{want, want, ""}, []any{
		storedGrants(listed),
		bucketGrants(t, url),
		note,
	})
}

func publishInvalid(t *testing.T, url string, id credential.ID) {
	t.Helper()
	key := "$KV." + tokens.Bucket + "." + string(id)
	if _, err := natsjstest.JetStream(t, url).Publish(t.Context(), key, []byte(`{}`)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestInitReportsTheInvalidEntriesItFinds(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)
	b.issue(t)
	publishInvalid(t, url, unknownID)

	report, err := b.admin.Init(t.Context(), oneReplica)
	got := b.outcome(t, report, err)

	difftest.Assert(t, "init on a bucket with one grant and one invalid entry", outcome{
		Text: tokens.BucketReport{
			Grants:  1,
			Invalid: []string{string(unknownID)},
		}.String(),
	}, got)
}

func TestListNotesTheInvalidEntriesBesideTheGrants(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)
	kept := b.issue(t)
	publishInvalid(t, url, unknownID)

	listed, note, err := b.admin.List(t.Context(), &shownTokens{})
	got := b.outcome(t, note, err)

	difftest.Assert(t, "listed grants and the note", []any{
		[]credential.ID{kept},
		outcome{
			Text: tokens.InvalidEntriesNote([]string{string(unknownID)}),
		},
	}, []any{
		tokensruntest.GrantIDs(listed),
		got,
	})
}

func TestRevokeExplainsEachOutcome(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)
	revoked := b.issue(t)
	lost := b.issue(t)
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(natsjstest.OnceOn(purgePrefix, natsjstest.LoseReply))
	proxied := newBench(t, proxy.URL())

	note, err := b.admin.Revoke(t.Context(), &shownTokens{}, revoked)
	first := b.outcome(t, note, err)
	note, err = b.admin.Revoke(t.Context(), &shownTokens{}, revoked)
	again := b.outcome(t, note, err)
	note, err = proxied.admin.Revoke(t.Context(), &shownTokens{}, lost)
	absent := proxied.outcome(t, note, err)

	difftest.Assert(t, "revoked, nothing to revoke, absent after a lost reply", []outcome{
		{
			Text: "ingest token " + string(revoked) + " revoked; " + refusedWithin,
		},
		{
			Code:    rolestack.ExitFailure,
			Refusal: "faultline tokens: revoke ingest token " + string(revoked) + unknownRevoke,
		},
		{
			Text: "ingest token " + string(lost) + absentAfterLoss,
		},
	}, []outcome{first, again, absent})
	difftest.Assert(t, "grants left", []storedGrant{}, bucketGrants(t, url))
}

func TestTheBucketRefusalsNameTheirNextStep(t *testing.T) {
	tests := []struct {
		name string
		args func(ctx context.Context, admin *Admin) error
		want string
	}{
		{
			name: "list without a bucket",
			args: func(ctx context.Context, admin *Admin) error {
				_, _, err := admin.List(ctx, &shownTokens{})
				return err
			},
			want: initHint,
		},
		{
			name: "revoke without a bucket",
			args: func(ctx context.Context, admin *Admin) error {
				_, err := admin.Revoke(ctx, &shownTokens{}, unknownID)
				return err
			},
			want: initHint,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			b := newBench(t, url)

			got := b.outcome(t, "", tt.args(t.Context(), b.admin))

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
	b := newBench(t, url)
	b.initialise(t)
	natsjstest.EditStream(t, url, tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.DenyPurge = true
	})

	report, err := b.admin.Init(t.Context(), oneReplica)
	got := b.outcome(t, report, err)

	difftest.Assert(t, "code, hint and the kept deny purge", []any{rolestack.ExitFailure, true, true}, []any{
		got.Code,
		strings.HasSuffix(got.Refusal, runbookHint),
		bucketConfig(t, url).DenyPurge,
	})
}

func TestIssueNeverRepairsADriftedBucketAndShowsNothing(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	b := newBench(t, url)
	b.initialise(t)
	natsjstest.DriftMaxAge(t, url, tokens.StreamName)
	out := &shownTokens{}

	_, err := b.admin.Issue(t.Context(), out, oneReplica, defaultTenant)
	got := b.outcome(t, "", err)

	difftest.Assert(t, "code, hint, max age, grants and nothing shown", []any{
		rolestack.ExitFailure,
		true,
		natsjstest.DriftedMaxAge,
		0,
		0,
	}, []any{
		got.Code,
		strings.HasSuffix(got.Refusal, "\n"+tokens.Hint(tokens.ErrBucketDrift)),
		bucketConfig(t, url).MaxAge,
		len(bucketGrants(t, url)),
		len(out.Shown),
	})
}

func TestAnIssueThatCannotReachNATSFailsAndShowsNothing(t *testing.T) {
	b := newBench(t, natsjstest.RefusedURL)
	out := &shownTokens{}

	_, err := b.admin.Issue(t.Context(), out, oneReplica, defaultTenant)
	got := b.outcome(t, "", err)

	difftest.Assert(t, "code, refusal and nothing shown", []any{rolestack.ExitFailure, true, 0}, []any{
		got.Code,
		strings.HasPrefix(got.Refusal, connectRefusal),
		len(out.Shown),
	})
}
