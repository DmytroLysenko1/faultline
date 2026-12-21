package natsjstest

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const clusteredNodes = 3

func TestReadyNamesWhyANodeDidNotStart(t *testing.T) {
	held := holdPort(t)
	tests := []struct {
		name    string
		args    func(options *server.Options)
		wantErr error
	}{
		{
			name: "a single node is ready",
			args: func(options *server.Options) {
				options.Cluster = server.ClusterOpts{}
			},
		},
		{
			name: "a route port held by another listener is reported as taken",
			args: func(options *server.Options) {
				options.Cluster.Port = held
				options.Routes = []*url.URL{
					{
						Scheme: routeScheme,
						Host:   net.JoinHostPort(porttest.LoopbackHost, strconv.Itoa(held)),
					},
				}
			},
			wantErr: errRoutePortTaken,
		},
		{
			name: "a clustered node without routes reports that it stopped",
			args: func(options *server.Options) {
				options.Routes = nil
			},
			wantErr: errStartFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &Cluster{
				tb: t,
			}
			t.Cleanup(cluster.stopAll)
			options := nodeOptions(t.TempDir(), 0, clusterPorts(t, clusteredNodes))
			tt.args(options)
			cluster.options = []*server.Options{
				options,
			}
			cluster.Servers = []*server.Server{
				nil,
			}
			cluster.logs = []*fatalLog{
				nil,
			}
			cluster.run(0)

			err := cluster.ready(0)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ready = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func holdPort(t *testing.T) int {
	t.Helper()
	listener, err := new(net.ListenConfig).Listen(t.Context(), porttest.Network, porttest.Loopback)
	if err != nil {
		t.Fatalf("hold a port: %v", err)
	}
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("release the held port: %v", err)
		}
	})
	return listener.Addr().(*net.TCPAddr).Port
}
