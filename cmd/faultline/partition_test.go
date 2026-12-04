package main

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
)

const (
	leaseKeyP0        = "processor.p0"
	leaseLossDeadline = 40 * time.Second
)

type partitionRun struct {
	logs *logtest.Buffer
	life *rolestack.Lifecycle
	role *rolestack.Stack
	sig  *signaltest.Notify
	done <-chan rolestack.ExitCode
}

func (r *partitionRun) stopCleanly(t *testing.T) {
	t.Helper()
	r.sig.Send()
	rolestacktest.AssertCode(t, <-r.done, rolestack.ExitOK, r.logs)
}

func leaseKeyExists(t *testing.T, url string) bool {
	t.Helper()
	kv, err := natsjstest.JetStream(t, url).KeyValue(t.Context(), lease.Bucket)
	if err != nil {
		t.Fatalf("lease bucket: %v", err)
	}
	_, err = kv.Get(t.Context(), leaseKeyP0)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		t.Fatalf("get lease key: %v", err)
	}
	return true
}
