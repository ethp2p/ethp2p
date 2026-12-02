package sim

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/identity"
)

type readinessObserver struct {
	broadcast.Observer
	ready *peerReadyTracker
}

func (o *readinessObserver) OnPeerSubscribed(peerID identity.PeerID, channelID broadcast.ChannelID) {
	o.Observer.OnPeerSubscribed(peerID, channelID)
	if o.ready != nil {
		o.ready.mark(peerID, channelID)
	}
}

type peerReadyTracker struct {
	channelID broadcast.ChannelID
	mu        sync.Mutex
	peers     map[identity.PeerID]struct{}
}

func newPeerReadyTracker(channelID broadcast.ChannelID) *peerReadyTracker {
	return &peerReadyTracker{
		channelID: channelID,
		peers:     make(map[identity.PeerID]struct{}),
	}
}

func (t *peerReadyTracker) mark(peerID identity.PeerID, channelID broadcast.ChannelID) {
	if channelID != t.channelID {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[peerID] = struct{}{}
}

func (t *peerReadyTracker) await(ctx context.Context, peers []int) error {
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
		if t.has(expected) {
			return nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (t *peerReadyTracker) has(expected map[identity.PeerID]struct{}) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for p := range expected {
		if _, ok := t.peers[p]; !ok {
			return false
		}
	}
	return true
}
