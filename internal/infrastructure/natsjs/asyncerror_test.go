package natsjs_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	deniedSubject     = "denied.x"
	deniedPublishes   = 200
	permittedUser     = "limited"
	permittedPassword = "limited"
)

func TestAnAsyncErrorIsWarnedOncePerClassAndCounted(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode, func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username: permittedUser,
				Password: permittedPassword,
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Deny: []string{deniedSubject},
					},
				},
			},
		}
	})
	logs := &logtest.Buffer{}
	address := strings.TrimPrefix(cluster.URLs()[0], "nats://")
	options := optionsFor(t, []string{"nats://" + permittedUser + ":" + permittedPassword + "@" + address})
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	conn := natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*options).WithLogger(logger))

	for range deniedPublishes {
		if err := conn.Publish.NATS.Publish(deniedSubject, nil); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	if err := conn.Publish.NATS.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	waittest.Eventually(t, "every violation counted", func() bool {
		return conn.Publish.AsyncErrors.Load() == deniedPublishes
	})

	if diff := cmp.Diff(1, len(logs.All(t, "nats.error"))); diff != "" {
		t.Errorf("nats.error lines (-want +got):\n%s", diff)
	}
}
