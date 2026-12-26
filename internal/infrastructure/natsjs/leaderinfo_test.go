package natsjs_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const quorumStream = "SPANS_P0"

func TestLeaderWithQuorum(t *testing.T) {
	peer := func(active time.Duration, offline, pending bool) *jetstream.PeerInfo {
		return &jetstream.PeerInfo{
			Active:  active,
			Offline: offline,
			Pending: pending,
		}
	}
	led := func(peers ...*jetstream.PeerInfo) *jetstream.ClusterInfo {
		return &jetstream.ClusterInfo{
			Leader:   "n0",
			Replicas: peers,
		}
	}
	fresh := time.Second
	tests := []struct {
		name     string
		replicas int
		cluster  *jetstream.ClusterInfo
		wantErr  error
	}{
		{
			name:     "no cluster info",
			replicas: 1,
			wantErr:  natsjs.ErrNoLeader,
		},
		{
			name:     "no leader",
			replicas: 3,
			cluster:  &jetstream.ClusterInfo{},
			wantErr:  natsjs.ErrNoLeader,
		},
		{
			name:     "a single server",
			replicas: 1,
			cluster: &jetstream.ClusterInfo{
				Leader: "n0",
			},
		},
		{
			name: "two fresh peers", replicas: 3,
			cluster: led(peer(fresh, false, false), peer(fresh, false, false)),
		},
		{
			name: "one fresh peer is a quorum of three", replicas: 3,
			cluster: led(peer(fresh, false, false), peer(time.Hour, false, false)),
		},
		{
			name: "peers silent past the freshness", replicas: 3, wantErr: natsjs.ErrNoQuorum,
			cluster: led(peer(natsjs.PeerFreshness+time.Nanosecond, false, false), nil),
		},
		{
			name: "a peer exactly at the freshness counts", replicas: 3,
			cluster: led(peer(natsjs.PeerFreshness, false, false)),
		},
		{
			name: "a peer never heard from", replicas: 3, wantErr: natsjs.ErrNoQuorum,
			cluster: led(peer(0, false, false)),
		},
		{
			name: "an offline peer", replicas: 3, wantErr: natsjs.ErrNoQuorum,
			cluster: led(peer(fresh, true, false)),
		},
		{
			name: "a pending peer", replicas: 3, wantErr: natsjs.ErrNoQuorum,
			cluster: led(peer(fresh, false, true)),
		},
		{
			name: "five replicas need two fresh peers", replicas: 5, wantErr: natsjs.ErrNoQuorum,
			cluster: led(peer(fresh, false, false)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := jetstream.StreamConfig{
				Name:     quorumStream,
				Replicas: tt.replicas,
			}
			info := &jetstream.StreamInfo{
				Config:  config,
				Cluster: tt.cluster,
			}
			if err := natsjs.LeaderWithQuorum(info); !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
