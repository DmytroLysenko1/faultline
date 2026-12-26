package natsunittest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	CloseWithin   = 5 * time.Second
	connectWithin = 2 * time.Second
)

func Settings(tb testing.TB, options *natsjs.ConnOptions) natsjs.ConnSettings {
	tb.Helper()
	settings, err := natsjs.NewConnSettings(options)
	if err != nil {
		tb.Fatalf("NewConnSettings: %v", err)
	}
	return settings
}

func Dial(tb testing.TB, options *natsjs.ConnOptions) *natsjs.Conn {
	tb.Helper()
	return DialSettings(tb, Settings(tb, options))
}

func DialAs(tb testing.TB, url, credsFile, name string) *natsjs.Conn {
	tb.Helper()
	return Dial(tb, OptionsOf(url, credsFile, name))
}

func OptionsOf(url, credsFile, name string) *natsjs.ConnOptions {
	return &natsjs.ConnOptions{
		URLs:           []string{url},
		CredsFile:      credsFile,
		Name:           name,
		ConnectTimeout: connectWithin,
		Clock:          clock.System{},
	}
}

func DialSettings(tb testing.TB, settings natsjs.ConnSettings) *natsjs.Conn {
	tb.Helper()
	conn := DialOnce(tb, settings)
	tb.Cleanup(func() {
		Close(tb, conn)
	})
	return conn
}

func DialOnce(tb testing.TB, settings natsjs.ConnSettings) *natsjs.Conn {
	tb.Helper()
	conn, err := natsjs.Dial(tb.Context(), settings)
	if err != nil {
		tb.Fatalf("Dial: %v", err)
	}
	return conn
}

func Close(tb testing.TB, conn *natsjs.Conn) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), CloseWithin)
	defer cancel()
	err := conn.Close(ctx)
	if forced, found := errors.AsType[*natsjs.CutError](err); found {
		tb.Logf("Close: %v", forced)
		return
	}
	if err != nil {
		tb.Errorf("Close: %v", err)
	}
}

func AssertPublishCut(t *testing.T, logs *logtest.Buffer) {
	t.Helper()
	warned := logs.All(t, natsjs.EventClosedByForce)
	if !slices.Contains(logtest.Values(warned, "connection"), any("publish")) {
		t.Errorf("%s lines = %v, want the publish link named", natsjs.EventClosedByForce, warned)
	}
}
