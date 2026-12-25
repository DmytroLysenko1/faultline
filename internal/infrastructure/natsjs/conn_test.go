package natsjs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func TestDialOpensThreeNamedConnectionsWithoutAReconnectBuffer(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)

	conn := dial(t, cluster)

	if !conn.Connected() {
		t.Fatal("a fresh connection reports itself disconnected")
	}
	var names []string
	for _, link := range []*natsjs.Link{conn.Publish, conn.Feed, conn.Control} {
		options := link.NATS.Opts
		if options.ReconnectBufSize != -1 {
			t.Errorf("%s keeps a reconnect buffer of %d bytes: a publish could reach the server after the retry",
				options.Name, options.ReconnectBufSize)
		}
		names = append(names, options.Name)
	}
	want := []string{connName + "-publish", connName + "-feed", connName + "-control"}
	if diff := cmp.Diff(want, names); diff != "" {
		t.Errorf("connection names (-want +got):\n%s", diff)
	}
}

func TestDialRefusesAServerThatCannotTakeTheLargestRecordWithItsHeaders(t *testing.T) {
	tests := []struct {
		name    string
		args    int32
		wantErr error
	}{
		{name: "the default 1 MiB", args: 1 << 20, wantErr: natsjs.ErrPayloadLimit},
		{name: "one byte short", args: record.MaxRecordBytes + natsjs.HeaderBudget - 1, wantErr: natsjs.ErrPayloadLimit},
		{name: "exactly enough", args: record.MaxRecordBytes + natsjs.HeaderBudget},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode, func(options *server.Options) {
				options.MaxPayload = tt.args
			})

			conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, optionsFor(t, cluster.URLs())))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Dial = %v, want %v", err, tt.wantErr)
			}
			if conn != nil {
				natsunittest.Close(t, conn)
			}
		})
	}
}

func TestConnSettingsRefuseOptionsDialCannotKeep(t *testing.T) {
	tests := []struct {
		name    string
		args    func(*natsjs.ConnOptions)
		wantErr error
	}{
		{
			name: "no urls",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = nil
			},
		},
		{
			name: "no name",
			args: func(o *natsjs.ConnOptions) {
				o.Name = ""
			},
		},
		{
			name: "no connect timeout",
			args: func(o *natsjs.ConnOptions) {
				o.ConnectTimeout = 0
			},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "no clock — async errors could not be throttled",
			args: func(o *natsjs.ConnOptions) {
				o.Clock = nil
			},
		},
		{
			name: "a client certificate without its key",
			args: func(o *natsjs.ConnOptions) {
				o.TLSCertFile = "client.pem"
			},
		},
		{
			name: "a client key without its certificate",
			args: func(o *natsjs.ConnOptions) {
				o.TLSKeyFile = "client-key.pem"
			},
		},
		{
			name: "a plaintext url off loopback",
			args: func(o *natsjs.ConnOptions) {
				o.URLs = []string{remoteURL}
			},
			wantErr: netaddr.ErrNotLoopback,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := optionsFor(t, []string{natsjstest.RefusedURL})
			tt.args(options)

			_, err := natsjs.NewConnSettings(options)

			if err == nil {
				t.Fatal("NewConnSettings accepted the options")
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("NewConnSettings = %v, want %v", err, tt.wantErr)
			}
		})
	}
	if _, err := natsjs.Dial(t.Context(), natsjs.ConnSettings{}); !errors.Is(err, natsjs.ErrInvalidConnOptions) {
		t.Errorf("Dial(zero settings) = %v, want ErrInvalidConnOptions", err)
	}
}

func TestDialToNobodyFails(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	urls := cluster.URLs()
	cluster.Stop(0)

	_, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, optionsFor(t, urls)))

	if err == nil {
		t.Error("Dial to a stopped server succeeded")
	}
}

func TestDialStaysWithinItsDeadline(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	urls := cluster.URLs()
	cluster.Stop(0)
	dead := []string{urls[0], natsjstest.RefusedURL, natsjstest.RefusedOtherURL}
	ctx, cancel := context.WithTimeout(t.Context(), dialDeadline)
	defer cancel()
	started := time.Now()

	_, err := natsjs.Dial(ctx, natsunittest.Settings(t, patientOptionsFor(t, dead)))

	if err == nil {
		t.Fatal("Dial to a dead list succeeded")
	}
	if took := time.Since(started); took >= natsjstest.SettleWithin {
		t.Errorf("Dial took %s with a %s deadline", took, dialDeadline)
	}
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelExpired()
	expiredSettings := natsunittest.Settings(t, optionsFor(t, urls))
	if _, err := natsjs.Dial(expired, expiredSettings); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Dial with an expired deadline = %v, want DeadlineExceeded", err)
	}
}

func TestCloseEndsEveryConnectionWithoutCountingAnOutage(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, optionsFor(t, cluster.URLs())))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}

	natsunittest.Close(t, conn)

	for _, link := range []*natsjs.Link{conn.Publish, conn.Feed, conn.Control} {
		if !link.NATS.IsClosed() || link.Disconnects.Load() != 0 {
			t.Errorf("%s: closed %t, disconnects %d; want closed and none", link.NATS.Opts.Name, link.NATS.IsClosed(),
				link.Disconnects.Load())
		}
	}
	if conn.Connected() {
		t.Error("a closed connection reports itself connected")
	}
}

func TestALostServerIsCountedAsADisconnectAndItsReturnAsAReconnect(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	conn := dial(t, cluster)

	cluster.Stop(0)
	waittest.Eventually(t, "the publish connection counts the lost server", func() bool {
		return conn.Publish.Disconnects.Load() > 0
	})
	cluster.Restart(0)

	waittest.Eventually(t, "the publish connection counts its return", func() bool {
		return conn.Publish.Reconnects.Load() > 0 && conn.Connected()
	})
}

func TestAReconnectAsksForAReprobeOfItsLink(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	reprobe := make(chan *natsjs.Link, reprobeRoom)
	options := optionsFor(t, cluster.URLs())
	conn := natsunittest.DialSettings(t, natsunittest.Settings(t, options).WithReprobe(reprobe))

	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "every link reconnects", func() bool {
		return len(reprobe) == reprobeRoom
	})

	names := map[*natsjs.Link]string{
		conn.Publish: "publish",
		conn.Feed:    "feed",
		conn.Control: "control",
	}
	var asked []string
	for range reprobeRoom {
		asked = append(asked, names[<-reprobe])
	}
	slices.Sort(asked)
	if diff := cmp.Diff([]string{"control", "feed", "publish"}, asked); diff != "" {
		t.Errorf("links asking for a reprobe (-want +got):\n%s", diff)
	}
}

const reprobeRoom = 3

func TestDialSharesItsDeadlineAmongSilentServers(t *testing.T) {
	silent := []*natsjstest.Endpoint{
		natsjstest.SilentEndpoint(t),
		natsjstest.SilentEndpoint(t),
		natsjstest.SilentEndpoint(t),
	}
	urls := lo.Map(silent, func(endpoint *natsjstest.Endpoint, _ int) string {
		return endpoint.URL
	})
	ctx, cancel := context.WithTimeout(t.Context(), dialDeadline)
	defer cancel()
	started := time.Now()

	_, err := natsjs.Dial(ctx, natsunittest.Settings(t, patientOptionsFor(t, urls)))

	if err == nil {
		t.Fatal("Dial to silent servers succeeded")
	}
	if took := time.Since(started); took >= natsjstest.SettleWithin {
		t.Errorf("Dial took %s with a %s deadline", took, dialDeadline)
	}
	waittest.Eventually(t, "every silent server dialled within the one deadline", func() bool {
		return lo.EveryBy(silent, func(endpoint *natsjstest.Endpoint) bool {
			return endpoint.Accepted() > 0
		})
	})
}

func TestDialGivesUpWhenItsCallerCancels(t *testing.T) {
	silent := natsjstest.SilentEndpoint(t).URL
	ctx, cancel := context.WithCancel(t.Context())
	stop := time.AfterFunc(dialDeadline/2, cancel)
	defer stop.Stop()
	started := time.Now()

	_, err := natsjs.Dial(ctx, natsunittest.Settings(t, patientOptionsFor(t, []string{silent})))

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial = %v, want the cancel", err)
	}
	if took := time.Since(started); took >= natsjstest.SettleWithin {
		t.Errorf("Dial returned %s after a cancel at %s, not before its %s connect timeout",
			took, dialDeadline/2, natsjstest.SettleWithin)
	}
}
