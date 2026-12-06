package main

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	testConnectTimeout = time.Second
	singleNATSNode     = 1
)

func hostPort(t *testing.T, raw string) string {
	t.Helper()
	return natsjstest.HostPort(t, raw)
}
