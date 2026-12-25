package natsjstest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	clusterNodes    = 3
	silentServerFor = 500 * time.Millisecond
)

func TestAnsweredByMissesAServerThatDoesNotRun(t *testing.T) {
	cluster := Start(t, clusterNodes)
	nc, err := nats.Connect(cluster.URLs()[0])
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	cluster.AwaitAnswers(nc)
	ctx, cancel := context.WithTimeout(t.Context(), silentServerFor)
	defer cancel()

	err = answeredBy(ctx, nc, clusterNodes+1)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("answeredBy one server more than runs = %v, want %v", err, context.DeadlineExceeded)
	}
}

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
