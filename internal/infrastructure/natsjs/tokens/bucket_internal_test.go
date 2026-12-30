package tokens

import (
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const adviseInitAgain = "run faultline tokens init to reconcile the token bucket; " +
	"if it reports that the bucket needs recreating, follow the runbook Tokens / recreate the bucket"

func TestOnlyASettingNATSCannotChangeAdvisesToRecreateTheBucket(t *testing.T) {
	aged := func(c *jetstream.StreamConfig) {
		c.MaxAge = natsjstest.DriftedMaxAge
	}
	tests := []struct {
		name    string
		args    func(c *jetstream.StreamConfig)
		update  func() natsjstest.Verdict
		want    string
		wantErr error
	}{
		{
			name:    "the update is not answered in time",
			args:    aged,
			update:  natsjstest.Drop,
			want:    adviseInitAgain,
			wantErr: ErrBucketDrift,
		},
		{
			name: "NATS has no room for the update",
			args: aged,
			update: func() natsjstest.Verdict {
				return natsjstest.Answer([]byte(natsjstest.NoRoomAnswer))
			},
			want:    adviseInitAgain,
			wantErr: ErrBucketDrift,
		},
		{
			name: "NATS cannot turn the setting off",
			args: func(c *jetstream.StreamConfig) {
				c.AllowMsgTTL = true
			},
			update:  natsjstest.Forward,
			want:    "follow the runbook Tokens / recreate the bucket",
			wantErr: ErrNeedsRecreate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := startBed(t, singleNode)
			b.createWith(t, singleNode, tt.args)
			proxy := natsjstest.StartProxy(t, b.cluster.URLs()[0])
			proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
				if f.Subject != streamAPI("UPDATE") {
					return natsjstest.Forward()
				}
				return tt.update()
			})
			conn := dial(t, []string{proxy.URL()})

			err := reconcileBucket(settleContext(t, lostBudget), conn, singleNode)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("reconcileBucket = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "advice", tt.want, Hint(err))
		})
	}
}
