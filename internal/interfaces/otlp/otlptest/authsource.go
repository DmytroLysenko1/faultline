package otlptest

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	admittingStaleness = 45 * time.Second
)

var admittingCheckedAt = time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)

type fixedDirectory struct {
	snapshot ingestauth.Snapshot
}

func (d fixedDirectory) Snapshot(context.Context) ingestauth.Snapshot {
	return d.snapshot
}

type AuthSource struct {
	Checked *ingestauth.Authenticator
}

func (s AuthSource) Authenticator() (*ingestauth.Authenticator, error) {
	return s.Checked, nil
}

func (AuthSource) TokensGroup(context.Context) slog.Attr {
	return slog.Attr{}
}

func AdmittingSource(tb testing.TB) AuthSource {
	tb.Helper()
	token, err := credential.Parse(Token)
	if err != nil {
		tb.Fatalf("Parse: %v", err)
	}
	grant, err := credential.NewGrant(token.ID, tenanttest.Tenant, token.Digest(), admittingCheckedAt)
	if err != nil {
		tb.Fatalf("NewGrant: %v", err)
	}
	directory := fixedDirectory{
		snapshot: ingestauth.Snapshot{
			Grants: credential.Grants{
				token.ID: grant,
			},
			CheckedAt: admittingCheckedAt,
		},
	}
	checked, err := ingestauth.NewAuthenticator(directory, clocktest.Fixed{
		At: admittingCheckedAt,
	}, ingestauth.Policy{
		Tenant:       tenanttest.Tenant,
		MaxStaleness: admittingStaleness,
		CheckHorizon: admittingStaleness,
	})
	if err != nil {
		tb.Fatalf("NewAuthenticator: %v", err)
	}
	return AuthSource{
		Checked: checked,
	}
}
