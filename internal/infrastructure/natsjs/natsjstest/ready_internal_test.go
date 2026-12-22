package natsjstest

import (
	"errors"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

func TestReadyNamesWhyANodeDidNotStart(t *testing.T) {
	tests := []struct {
		name    string
		args    func(options *server.Options)
		wantErr error
	}{
		{
			name: "a single node is ready",
			args: func(*server.Options) {},
		},
		{
			name: "a clustered node without routes reports that it stopped",
			args: func(options *server.Options) {
				joinCluster(options, porttest.Refused)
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
			options := nodeOptions(t.TempDir(), 0)
			tt.args(options)
			cluster.launch(0, options)

			err := cluster.ready(0)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ready = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
