package natsjs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	PeerFreshness = 3 * time.Second
	quorumDivisor = 2
)

var (
	ErrNoLeader = errors.New("stream answered without a group leader")
	ErrNoQuorum = errors.New("stream leader does not see a quorum")
)

func LeaderInfo(ctx context.Context, js jetstream.JetStream, name string) (*jetstream.StreamInfo, error) {
	stream, err := js.Stream(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("read stream %s: %w", name, err)
	}
	info := stream.CachedInfo()
	if err := LeaderWithQuorum(info); err != nil {
		return nil, err
	}
	return info, nil
}

func LeaderWithQuorum(info *jetstream.StreamInfo) error {
	if info.Cluster == nil || info.Cluster.Leader == "" {
		return fmt.Errorf("stream %s: %w", info.Config.Name, ErrNoLeader)
	}
	seen := 1 + currentPeers(info.Cluster.Replicas)
	if need := info.Config.Replicas/quorumDivisor + 1; seen < need {
		return fmt.Errorf("stream %s leader sees %d of %d needed: %w", info.Config.Name, seen, need, ErrNoQuorum)
	}
	return nil
}

func currentPeers(peers []*jetstream.PeerInfo) int {
	current := 0
	for _, peer := range peers {
		if peerCurrent(peer) {
			current++
		}
	}
	return current
}

func peerCurrent(peer *jetstream.PeerInfo) bool {
	return peer != nil &&
		!peer.Offline &&
		!peer.Pending &&
		peer.Active > 0 &&
		peer.Active <= PeerFreshness
}
