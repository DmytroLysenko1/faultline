package p

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sync/errgroup"
)

func timeWaits() {
	time.Sleep(1)
	<-time.After(1)
	time.AfterFunc(1, func() {})
	_ = time.Tick(1)
	_ = time.NewTicker(1)
	_ = time.NewTimer(1)
}

func deadlines(ctx context.Context) {
	_, _ = context.WithTimeout(ctx, 1)
	_, _ = context.WithTimeoutCause(ctx, 1, nil)
	_, _ = context.WithDeadline(ctx, time.Time{})
	_, _ = context.WithDeadlineCause(ctx, time.Time{}, nil)
	context.AfterFunc(ctx, func() {})
}

func spawns(group *errgroup.Group) {
	var wait sync.WaitGroup
	wait.Go(func() {})
	group.Go(func() error { return nil })
	group.TryGo(func() error { return nil })
}

func errorsUsed(err error) error {
	_ = errors.Is(err, err)
	var target *os.PathError
	_ = errors.As(err, &target)
	_, _ = errors.AsType[*os.PathError](err)
	_ = errors.Join(err)
	_ = errors.Unwrap(err)
	_ = errors.New("x")
	return fmt.Errorf("x: %w", err)
}

func membership(list []int) {
	_ = slices.Contains(list, 1)
	_ = slices.Index(list, 1)
	_ = slices.Max(list)
}

func environment(request *http.Request) {
	os.Exit(1)
	_ = os.Getenv("A")
	_, _ = os.LookupEnv("A")
	_ = os.Environ()
	_ = os.ExpandEnv("A")
	_ = os.Expand("A", nil)
	_, _ = syscall.Getenv("A")
	_ = syscall.Environ()
	_, _ = os.UserHomeDir()
	_, _ = os.UserConfigDir()
	_, _ = os.UserCacheDir()
	_ = os.TempDir()
	_, _ = http.ProxyFromEnvironment(request)
}

func harness(m *testing.M, t *testing.T) {
	goleak.VerifyTestMain(m)
	synctest.Test(t, func(t *testing.T) {})
	go func() {}()
}
