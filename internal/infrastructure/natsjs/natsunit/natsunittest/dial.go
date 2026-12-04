package natsunittest

import (
	"context"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const CloseWithin = 5 * time.Second

func Dial(tb testing.TB, options *natsjs.ConnOptions) *natsjs.Conn {
	tb.Helper()
	conn := DialOnce(tb, options)
	tb.Cleanup(func() {
		Close(tb, conn)
	})
	return conn
}

func DialOnce(tb testing.TB, options *natsjs.ConnOptions) *natsjs.Conn {
	tb.Helper()
	conn, err := natsjs.Dial(tb.Context(), options)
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
