package main

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const singleTokenReplica = 1

var testTokenIssuedAt = time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)

func createTokenBucket(t *testing.T, urls ...string) {
	t.Helper()
	conn := dialOnce(t, urls...)
	defer natsunittest.Close(t, conn)
	if err := tokens.CreateBucket(t.Context(), conn, singleTokenReplica); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
}

func dialOnce(t *testing.T, urls ...string) *natsjs.Conn {
	t.Helper()
	options := natsSetup(t, rights.TokensName, urls...).connOptions(clock.System{})
	return natsunittest.DialOnce(t, natsunittest.Settings(t, options))
}

func grantTestToken(t *testing.T, tenant string, urls ...string) {
	t.Helper()
	grantToken(t, otlptest.Token, tenant, urls...)
}

func grantToken(t *testing.T, raw string, tenant string, urls ...string) {
	t.Helper()
	conn := dialOnce(t, urls...)
	defer natsunittest.Close(t, conn)
	if err := tokens.CreateBucket(t.Context(), conn, singleTokenReplica); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	store, err := tokens.OpenStore(t.Context(), conn, clock.System{})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	token, err := credential.Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	grant, err := credential.NewGrant(token.ID, tenant, token.Digest(), testTokenIssuedAt)
	if err != nil {
		t.Fatalf("NewGrant: %v", err)
	}
	if err := store.Register(t.Context(), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
}
