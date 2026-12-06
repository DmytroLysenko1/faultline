package natsunittest

import (
	"context"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const CloseWithin = 5 * time.Second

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
	if err := conn.Close(ctx); err != nil {
		tb.Errorf("Close: %v", err)
	}
}
