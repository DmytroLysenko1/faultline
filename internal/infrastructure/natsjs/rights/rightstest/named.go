package rightstest

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	InstanceSuffix = "-test"
	LinkSeparator  = "-"
	ConnectTimeout = time.Second
)

func Instance(user string) string {
	return user + InstanceSuffix
}

func ByClientName(clientName string) (natsjstest.Rights, bool) {
	user, found := UserOf(clientName)
	if !found {
		return natsjstest.Rights{}, false
	}
	return Of(user)
}

func UserOf(clientName string) (string, bool) {
	instance, _, linked := strings.CutLast(clientName, LinkSeparator)
	if !linked {
		return "", false
	}
	return strings.CutSuffix(instance, InstanceSuffix)
}

func NamedAuth() func(*server.Options) {
	return natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: ByClientName,
	})
}

func StartNATS(tb testing.TB, nodes int, configure ...func(*server.Options)) *natsjstest.Cluster {
	tb.Helper()
	return natsjstest.Start(tb, nodes, append([]func(*server.Options){NamedAuth()}, configure...)...)
}

func ConnOptions(tb testing.TB, user string, urls ...string) *natsjs.ConnOptions {
	tb.Helper()
	return &natsjs.ConnOptions{
		URLs:           urls,
		CredsFile:      natsjstest.WriteCreds(tb),
		Name:           Instance(user),
		ConnectTimeout: ConnectTimeout,
		InboxPrefix:    natsjs.RoleInboxPrefix(user),
		Clock:          clock.System{},
	}
}

const (
	StreamBytes = 64 << 20
	DedupWindow = 5 * time.Minute
)

func Topology() natsjs.Topology {
	return natsjs.Topology{
		Partitions:           1,
		Replicas:             1,
		MaxBytesPerPartition: StreamBytes,
		DuplicateWindow:      DedupWindow,
		Compression:          natsjs.CompressionNone,
		ConfigVersion:        natsjs.StreamConfigVersion,
	}
}

func EnsureStreams(tb testing.TB, urls ...string) {
	tb.Helper()
	conn := natsunittest.Dial(tb, ConnOptions(tb, rights.ProvisionerName, urls...))
	if err := conn.EnsureTopology(tb.Context(), Topology()); err != nil {
		tb.Fatalf("EnsureTopology: %v", err)
	}
}
