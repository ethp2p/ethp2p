package stackhost

import (
	"context"
	"encoding/binary"
	"io"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

var quicSuffix = ma.StringCast("/quic-v1")

// Host shutdown closes subscriptions before joining publishers because libp2p
// event emission can block on any subscriber that has stopped receiving.
type hostBus struct {
	event.Bus
	mu   sync.Mutex
	subs map[*hostSubscription]struct{}
}

func newHostBus() *hostBus {
	return &hostBus{Bus: eventbus.NewBus(), subs: make(map[*hostSubscription]struct{})}
}

type hostSubscription struct {
	event.Subscription
	close func() error
}

func (s *hostSubscription) Close() error { return s.close() }

func (b *hostBus) Subscribe(typ any, opts ...event.SubscriptionOpt) (event.Subscription, error) {
	b.mu.Lock()
	if b.subs == nil {
		b.mu.Unlock()
		return nil, errClosed
	}
	b.mu.Unlock()
	raw, err := b.Bus.Subscribe(typ, opts...)
	if err != nil {
		return nil, err
	}
	s := &hostSubscription{Subscription: raw}
	s.close = sync.OnceValue(func() error {
		err := raw.Close()
		b.mu.Lock()
		delete(b.subs, s)
		b.mu.Unlock()
		return err
	})
	b.mu.Lock()
	if b.subs == nil {
		b.mu.Unlock()
		_ = s.Close()
		return nil, errClosed
	}
	b.subs[s] = struct{}{}
	b.mu.Unlock()
	return s, nil
}

func (b *hostBus) close() {
	b.mu.Lock()
	subs := slices.Collect(maps.Keys(b.subs))
	b.subs = nil
	b.mu.Unlock()
	var wg sync.WaitGroup
	for _, s := range subs {
		wg.Go(func() { _ = s.Close() })
	}
	wg.Wait()
}

func newPeerstore(stack *ethp2p.Stack) (peerstore.Peerstore, error) {
	store, err := pstoremem.NewPeerstore()
	if err != nil {
		return nil, err
	}
	store.AddAddrs(peer.ID(stack.PeerID()), recordAddrs(stack.LocalRecord()), peerstore.PermanentAddrTTL)
	return store, nil
}

func (h *Host) remember(info ethp2p.PeerInfo) {
	h.store.AddAddrs(peer.ID(info.ID), recordAddrs(info.Record), peerstore.RecentlyConnectedAddrTTL)
}

func recordAddrs(record *enr.Record) []ma.Multiaddr {
	if record == nil {
		return nil
	}
	var addrs []ma.Multiaddr
	for _, ap := range record.QUIC() {
		addr, err := manet.FromNetAddr(net.UDPAddrFromAddrPort(ap))
		if err == nil {
			addrs = append(addrs, ma.Join(addr, quicSuffix))
		}
	}
	return addrs
}

func firstAddr(addrs []ma.Multiaddr) ma.Multiaddr {
	if len(addrs) == 0 {
		return nil
	}
	return addrs[0]
}

func nativeAddr(addr ma.Multiaddr) netip.AddrPort {
	before, last := ma.SplitLast(addr)
	if last == nil || last.Protocol().Code != ma.P_QUIC_V1 {
		return netip.AddrPort{}
	}
	a, err := manet.ToNetAddr(before)
	if err != nil {
		return netip.AddrPort{}
	}
	if udp, ok := a.(*net.UDPAddr); ok && udp.Port > 0 {
		return udp.AddrPort()
	}
	return netip.AddrPort{}
}

// Each generation sends its initial protocol inventory on one native uni
// stream to let GossipSub discover peers after startup without a round trip.
const maxAnnouncedProtocols = 64

func (c *conn) announce() {
	var ids []protocol.ID
	for _, id := range c.net.host.mux.Protocols() {
		if len(id) > 0 && len(id) <= maxProtocolLen {
			ids = append(ids, id)
			if len(ids) == maxAnnouncedProtocols {
				break
			}
		}
	}
	frame := binary.AppendUvarint(nil, uint64(len(ids)))
	for _, id := range ids {
		frame = appendProtocol(frame, id)
	}
	ctx, cancel := context.WithTimeout(c.ctx, headerTimeout)
	defer cancel()
	s, err := c.route.OpenUniStream(ctx)
	if err != nil {
		return
	}
	deadline, _ := ctx.Deadline()
	_ = s.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { s.CancelWrite(0) })
	_, err = s.Write(frame)
	if stop() && err == nil {
		_ = s.Close()
	} else {
		s.CancelWrite(0)
	}
}

func (c *conn) receiveAnnouncement() {
	ctx, cancel := context.WithTimeout(c.ctx, headerTimeout)
	defer cancel()
	s, err := c.route.AcceptUniStream(ctx)
	if err != nil {
		return
	}
	defer s.CancelRead(0)
	deadline, _ := ctx.Deadline()
	_ = s.SetReadDeadline(deadline)
	stop := context.AfterFunc(c.ctx, func() { s.CancelRead(0) })
	defer stop()
	var count [1]byte // maxAnnouncedProtocols fits in one uvarint byte.
	if _, err := io.ReadFull(s, count[:]); err != nil || count[0] > maxAnnouncedProtocols {
		return
	}
	ids := make([]protocol.ID, 0, count[0])
	for range count[0] {
		id, err := readProtocol(s)
		if err != nil || id == "" {
			return
		}
		ids = append(ids, id)
	}
	n := c.net
	n.mu.Lock()
	if n.peers[c.RemotePeer()] != c || c.IsClosed() {
		n.mu.Unlock()
		return
	}
	c.announced = true
	c.announcedIDs = ids
	if len(ids) != 0 {
		err = n.Peerstore().SetProtocols(c.RemotePeer(), ids...)
	}
	n.mu.Unlock()
	if err == nil && len(ids) != 0 {
		_ = n.host.protocolUpdates.Emit(event.EvtPeerProtocolsUpdated{Peer: c.RemotePeer(), Added: ids})
	}
}
