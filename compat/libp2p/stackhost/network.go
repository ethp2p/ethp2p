package stackhost

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

type stackNetwork struct {
	host *Host

	mu        sync.Mutex
	peers     map[peer.ID]*conn
	notifiees map[network.Notifiee]struct{}
	handler   network.StreamHandler
	changed   chan struct{}
}

var _ network.Network = (*stackNetwork)(nil)

func (n *stackNetwork) reconcile(infos []ethp2p.PeerInfo, handles map[ethp2p.ConnID]*ethp2p.Peer) {
	n.mu.Lock()
	next := make(map[peer.ID]*conn, len(infos))
	var added, removed []*conn
	for _, info := range infos {
		p := handles[info.Conn]
		if p == nil || p.Context().Err() != nil {
			continue
		}
		id := peer.ID(info.ID)
		c := n.peers[id]
		if c == nil || c.route.ConnID() != info.Conn {
			ctx, cancel := context.WithCancel(n.host.ctx)
			c = &conn{net: n, route: p, info: info, ctx: ctx, cancel: cancel, streams: make(map[*stream]struct{})}
			n.host.remember(info)
			added = append(added, c)
		}
		next[id] = c
	}
	for id, c := range n.peers {
		if next[id] != c {
			if len(c.announcedIDs) > 0 {
				_ = n.Peerstore().RemoveProtocols(id, c.announcedIDs...)
				c.announcedIDs = nil
			}
			removed = append(removed, c)
		}
	}
	n.peers = next
	maps.DeleteFunc(handles, func(_ ethp2p.ConnID, p *ethp2p.Peer) bool { return p.Context().Err() != nil })
	close(n.changed)
	n.changed = make(chan struct{})
	if len(added)+len(removed) == 0 {
		n.mu.Unlock()
		return
	}
	notifiees := slices.Collect(maps.Keys(n.notifiees))
	n.mu.Unlock()

	for _, c := range removed {
		c.stop()
		for _, cb := range notifiees {
			cb.Disconnected(n, c)
		}
	}
	for _, c := range added {
		n.host.wg.Go(c.acceptStreams)
		n.host.wg.Go(c.announce)
		n.host.wg.Go(c.receiveAnnouncement)
		for _, cb := range notifiees {
			cb.Connected(n, c)
		}
	}
}

func (n *stackNetwork) Peerstore() peerstore.Peerstore         { return n.host.Peerstore() }
func (n *stackNetwork) LocalPeer() peer.ID                     { return n.host.ID() }
func (n *stackNetwork) Close() error                           { return n.host.Close() }
func (*stackNetwork) ResourceManager() network.ResourceManager { return &network.NullResourceManager{} }
func (n *stackNetwork) ListenAddresses() []ma.Multiaddr        { return n.host.Addrs() }
func (n *stackNetwork) InterfaceListenAddresses() ([]ma.Multiaddr, error) {
	return n.ListenAddresses(), nil
}
func (*stackNetwork) Listen(...ma.Multiaddr) error {
	return errors.New("stackhost: the caller configures the Stack endpoint")
}

func (n *stackNetwork) SetStreamHandler(handler network.StreamHandler) {
	n.mu.Lock()
	n.handler = handler
	n.mu.Unlock()
}

func (n *stackNetwork) streamHandler() network.StreamHandler {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.handler
}

func (n *stackNetwork) Notify(cb network.Notifiee) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notifiees[cb] = struct{}{}
}

func (n *stackNetwork) StopNotify(cb network.Notifiee) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.notifiees, cb)
}

func (n *stackNetwork) lookup(id peer.ID) (*conn, <-chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := n.peers[id]
	if c != nil && c.IsClosed() {
		c = nil
	}
	return c, n.changed
}

func (n *stackNetwork) Peers() []peer.ID {
	n.mu.Lock()
	defer n.mu.Unlock()
	ids := make([]peer.ID, 0, len(n.peers))
	for id, c := range n.peers {
		if !c.IsClosed() {
			ids = append(ids, id)
		}
	}
	return ids
}

func (n *stackNetwork) Conns() []network.Conn {
	n.mu.Lock()
	defer n.mu.Unlock()
	conns := make([]network.Conn, 0, len(n.peers))
	for c := range maps.Values(n.peers) {
		if !c.IsClosed() {
			conns = append(conns, c)
		}
	}
	return conns
}

func (n *stackNetwork) ConnsToPeer(id peer.ID) []network.Conn {
	if c, _ := n.lookup(id); c != nil {
		return []network.Conn{c}
	}
	return nil
}

func (n *stackNetwork) Connectedness(id peer.ID) network.Connectedness {
	if c, _ := n.lookup(id); c != nil {
		return network.Connected
	}
	return network.NotConnected
}

func (n *stackNetwork) ClosePeer(id peer.ID) error {
	if c, _ := n.lookup(id); c != nil {
		return c.Close()
	}
	return nil
}

func (n *stackNetwork) NewStream(ctx context.Context, id peer.ID) (network.Stream, error) {
	return n.host.NewStream(ctx, id)
}

func (n *stackNetwork) CanDial(id peer.ID, addr ma.Multiaddr) bool {
	return id != n.LocalPeer() && nativeAddr(addr).IsValid()
}

func (n *stackNetwork) DialPeer(ctx context.Context, id peer.ID) (network.Conn, error) {
	ctx, cleanup, err := n.host.active(ctx)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if c, _ := n.lookup(id); c != nil {
		return c, nil
	}
	for _, info := range n.host.stack.Peers() {
		if info.ID == identity.PeerID(id) {
			return n.awaitConn(ctx, info)
		}
	}
	if nodial, _ := network.GetNoDial(ctx); nodial {
		return nil, network.ErrNoConn
	}
	if id == "" || id == n.LocalPeer() {
		return nil, fmt.Errorf("stackhost: invalid remote peer %q", id)
	}
	dialErr := errors.New("stackhost: no native QUIC address")
	for _, addr := range n.Peerstore().Addrs(id) {
		ap := nativeAddr(addr)
		if !ap.IsValid() {
			continue
		}
		info, err := n.host.stack.Dial(ctx, ap, identity.PeerID(id))
		if err == nil {
			return n.awaitConn(ctx, info)
		}
		dialErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, dialErr
}

func (n *stackNetwork) awaitConn(ctx context.Context, info ethp2p.PeerInfo) (network.Conn, error) {
	if !slices.Contains(info.Protocols, n.host.reg.Protocol()) {
		return nil, errNotRegistered
	}
	for {
		c, changed := n.lookup(peer.ID(info.ID))
		if c != nil && c.route.ConnID() >= info.Conn {
			return c, nil
		}
		if !slices.ContainsFunc(n.host.stack.Peers(), func(p ethp2p.PeerInfo) bool {
			return p.ID == info.ID && p.Conn >= info.Conn && slices.Contains(p.Protocols, n.host.reg.Protocol())
		}) {
			return nil, ethp2p.ErrPeerClosed
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

type conn struct {
	net    *stackNetwork
	route  *ethp2p.Peer
	info   ethp2p.PeerInfo
	ctx    context.Context
	cancel context.CancelFunc

	// Protected by net.mu: current generation's announced protocol inventory.
	announced    bool
	announcedIDs []protocol.ID

	mu      sync.Mutex
	streams map[*stream]struct{}
}

var _ network.Conn = (*conn)(nil)

func (c *conn) ID() string                     { return strconv.FormatUint(uint64(c.route.ConnID()), 10) }
func (c *conn) LocalPeer() peer.ID             { return c.net.LocalPeer() }
func (c *conn) RemotePeer() peer.ID            { return peer.ID(c.route.ID()) }
func (c *conn) RemotePublicKey() crypto.PubKey { return c.net.Peerstore().PubKey(c.RemotePeer()) }
func (c *conn) LocalMultiaddr() ma.Multiaddr   { return firstAddr(c.net.ListenAddresses()) }
func (c *conn) RemoteMultiaddr() ma.Multiaddr  { return firstAddr(recordAddrs(c.info.Record)) }
func (c *conn) ConnState() network.ConnectionState {
	mux := protocol.ID(transport.AlpnEthp2pPrefix)
	if c.info.Profile == transport.ProfileDirection {
		mux = protocol.ID(transport.AlpnEthp2pDir)
	}
	return network.ConnectionState{Transport: "quic-v1", Security: "/tls/1.0.0", StreamMultiplexer: mux}
}
func (*conn) Scope() network.ConnScope { return &network.NullScope{} }
func (c *conn) IsClosed() bool         { return c.ctx.Err() != nil || c.route.Context().Err() != nil }
func (c *conn) As(target any) bool {
	if out, ok := target.(**conn); ok {
		*out = c
		return true
	}
	return false
}

func (c *conn) Close() error {
	c.net.host.stack.Disconnect(c.route.ID(), c.route.ConnID())
	return nil
}

// CloseWithError closes this generation with the Stack's native closing code.
func (c *conn) CloseWithError(network.ConnErrorCode) error { return c.Close() }

func (c *conn) NewStream(ctx context.Context) (network.Stream, error) { return c.open(ctx, "") }

func (c *conn) GetStreams() []network.Stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]network.Stream, 0, len(c.streams))
	for s := range c.streams {
		out = append(out, s)
	}
	return out
}

func (c *conn) Stat() network.ConnStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	dir := network.DirInbound
	if c.info.Outbound {
		dir = network.DirOutbound
	}
	return network.ConnStats{Stats: network.Stats{Direction: dir, Opened: c.info.Since}, NumStreams: len(c.streams)}
}

func (c *conn) stop() {
	c.cancel()
	c.route.Stop()
	for _, s := range c.GetStreams() {
		_ = s.Reset()
	}
}
