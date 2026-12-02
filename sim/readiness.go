package sim

import (
	"context"
	"fmt"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/identity"
)

func awaitTopicPeers(ctx context.Context, topic *broadcast.Topic, peers []int) error {
	expected := make(map[identity.PeerID]struct{}, len(peers))
	for _, p := range peers {
		_, pid, err := nodeIdentity(p)
		if err != nil {
			return fmt.Errorf("derive identity for peer %d: %w", p, err)
		}
		expected[pid] = struct{}{}
	}
	if len(expected) == 0 {
		return nil
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if hasAllTopicPeers(topic.Peers(), expected) {
			return nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func hasAllTopicPeers(got []identity.PeerID, expected map[identity.PeerID]struct{}) bool {
	if len(got) < len(expected) {
		return false
	}
	seen := make(map[identity.PeerID]struct{}, len(got))
	for _, p := range got {
		seen[p] = struct{}{}
	}
	for p := range expected {
		if _, ok := seen[p]; !ok {
			return false
		}
	}
	return true
}
