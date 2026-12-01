package broadcast

import (
	"context"
	"maps"
	"slices"
	"sync"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
)

// EngineConfig holds configuration for an Engine.
type EngineConfig struct {
	Observer Observer
}

// Engine manages broadcast channels, peer lifecycles, and routing.
// Lock hierarchy: Engine.mu -> PeerConn.out.mu (leaf). Channel.run never
// acquires Engine.mu, and sends to h.inbox always select on h.done and e.ctx.
type Engine struct {
	config EngineConfig

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	channels  map[ChannelID]*channelHandle
	peers     map[identity.PeerID]*PeerConn // handshook peers keyed by ID
	livePeers map[*PeerConn]struct{}        // all started PeerConns until onPeerGone
}

// NewEngine constructs a ready Engine.
func NewEngine(config EngineConfig) *Engine {
	if config.Observer == nil {
		config.Observer = NoOpObserver{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{
		config:    config,
		channels:  make(map[ChannelID]*channelHandle),
		peers:     make(map[identity.PeerID]*PeerConn),
		livePeers: make(map[*PeerConn]struct{}),
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Serve accepts peers from reg and runs broadcast bindings for them until ctx
// is cancelled, reg is closed, or the engine closes.
func (e *Engine) Serve(ctx context.Context, reg *ethp2p.Registration) error {
	bound, cleanup := joinContext(ctx, e.ctx, nil)
	defer cleanup()

	for {
		peer, err := reg.AcceptPeer(bound)
		if err != nil {
			if e.ctx.Err() != nil {
				return ErrEngineClosed
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if p := e.bindPeer(peer); p == nil {
			if e.ctx.Err() != nil {
				return ErrEngineClosed
			}
		}
	}
}

// Close stops the engine, closes all active broadcast bindings, and waits for
// all peer and channel goroutines to exit. Idempotent.
func (e *Engine) Close() error {
	e.cancel()

	e.mu.Lock()
	peers := slices.Collect(maps.Keys(e.livePeers))
	chs := slices.Collect(maps.Values(e.channels))
	e.mu.Unlock()

	for _, p := range peers {
		if p.handle != nil {
			p.handle.Close(wire.Closing)
		}
		p.cancel(nil)
	}
	e.wg.Wait()
	for _, h := range chs {
		<-h.done
	}
	return nil
}

// DropChannel unregisters a channel from the engine.
func (e *Engine) DropChannel(id ChannelID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.removeChannelLocked(id)
}

// channelHandle is the producer side of one Channel actor, shared by the
// engine and every PeerConn bound to it. It is immutable after creation.
type channelHandle struct {
	inbox chan<- channelEvent
	// ctx is the channel's lifetime: producers stop once it ends, and
	// Channel.drainInbox runs only after it ends.
	ctx  context.Context
	done <-chan struct{} // actor exited
}

func (e *Engine) addChannel(id ChannelID, h *channelHandle, start func()) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ctx.Err() != nil {
		return ErrEngineClosed
	}
	if _, ok := e.channels[id]; ok {
		e.config.Observer.OnChannelAttached(id, ErrChannelExists)
		return ErrChannelExists
	}
	e.channels[id] = h
	if start != nil {
		start()
	}
	e.config.Observer.OnChannelAttached(id, nil)

	// Bind existing peers that already declared this channel during handshake,
	// and notify all handshook peers of our new subscription.
	for _, p := range e.peers {
		if _, ok := p.subs[id]; ok {
			p.setChannelLocked(id, h)
			e.sendChannelChange(h, channelPeerChange{peerID: p.id, peerRef: p})
		}
		p.out.announce(id, true)
	}
	return nil
}

func (e *Engine) removeChannelLocked(id ChannelID) {
	if _, ok := e.channels[id]; !ok {
		return
	}
	for _, p := range e.peers {
		p.setChannelLocked(id, nil)
		p.out.announce(id, false)
	}
	delete(e.channels, id)
	e.config.Observer.OnChannelDropped(id)
}

func (e *Engine) bindPeer(peer *ethp2p.Peer) *PeerConn {
	e.mu.Lock()
	if e.ctx.Err() != nil || peer.Context().Err() != nil {
		e.mu.Unlock()
		peer.Close(wire.Closing)
		return nil
	}
	p := newPeerConn(e, peer.Context(), peer.ID(), peer)
	p.announced = slices.Collect(maps.Keys(e.channels))
	e.livePeers[p] = struct{}{}
	p.startOn(&e.wg)
	e.mu.Unlock()
	return p
}

func (e *Engine) onPeerReady(p *PeerConn, channels []ChannelID) bool {
	e.mu.Lock()
	if e.ctx.Err() != nil || p.ctx.Err() != nil {
		e.mu.Unlock()
		return false
	}
	if e.livePeers != nil {
		if _, live := e.livePeers[p]; !live {
			e.mu.Unlock()
			return false
		}
	}

	if old := e.peers[p.id]; old != nil && old != p {
		for channelID := range old.subs {
			if h := e.channels[channelID]; h != nil {
				e.sendChannelChange(h, channelPeerChange{peerID: old.id})
			}
		}
	}
	e.peers[p.id] = p
	subs := make(map[ChannelID]struct{}, len(channels))
	bound := make(map[ChannelID]*channelHandle)
	for _, channelID := range channels {
		if _, exists := subs[channelID]; exists {
			continue
		}
		subs[channelID] = struct{}{}
		if h, ok := e.channels[channelID]; ok {
			bound[channelID] = h
		}
	}
	p.subs = subs
	p.channels.Store(&bound)

	// Initialize Hello sync BEFORE any subsequent addChannel/DropChannel can
	// call p.out.announce after releasing e.mu.
	p.out.syncLocal(p.announced, slices.Collect(maps.Keys(e.channels)))

	for _, h := range bound {
		e.sendChannelChange(h, channelPeerChange{peerID: p.id, peerRef: p})
	}
	e.mu.Unlock()

	e.config.Observer.OnPeerHandshook(p.id, channels)
	for _, channelID := range channels {
		e.config.Observer.OnPeerSubscribed(p.id, channelID)
	}
	return true
}

func (e *Engine) onPeerSub(p *PeerConn, id ChannelID) {
	e.mu.Lock()
	if e.peers[p.id] != p {
		e.mu.Unlock()
		return
	}
	if _, subscribed := p.subs[id]; subscribed {
		e.mu.Unlock()
		return
	}
	p.subs[id] = struct{}{}
	if h, ok := e.channels[id]; ok {
		p.setChannelLocked(id, h)
		e.sendChannelChange(h, channelPeerChange{peerID: p.id, peerRef: p})
	}
	e.mu.Unlock()
	e.config.Observer.OnPeerSubscribed(p.id, id)
}

func (e *Engine) onPeerUnsub(p *PeerConn, id ChannelID) {
	e.mu.Lock()
	if e.peers[p.id] != p {
		e.mu.Unlock()
		return
	}
	if _, subscribed := p.subs[id]; !subscribed {
		e.mu.Unlock()
		return
	}
	delete(p.subs, id)
	p.setChannelLocked(id, nil)
	if h := e.channels[id]; h != nil {
		e.sendChannelChange(h, channelPeerChange{peerID: p.id})
	}
	e.mu.Unlock()
	e.config.Observer.OnPeerUnsubscribed(p.id, id)
}

func (e *Engine) onPeerGone(p *PeerConn, cause error) {
	e.mu.Lock()
	delete(e.livePeers, p)
	if e.peers[p.id] == p {
		delete(e.peers, p.id)
		for channelID := range p.subs {
			if h := e.channels[channelID]; h != nil {
				e.sendChannelChange(h, channelPeerChange{peerID: p.id})
			}
		}
	}
	e.mu.Unlock()
	e.config.Observer.OnPeerGone(p.id, cause)
}

func (e *Engine) sendChannelChange(h *channelHandle, ev channelPeerChange) {
	select {
	case h.inbox <- ev:
	case <-h.done:
	case <-e.ctx.Done():
	}
}

func joinContext(parent, bound context.Context, boundCause error) (context.Context, func()) {
	joined, cancel := context.WithCancelCause(parent)
	cancelBound := func() {
		if boundCause != nil {
			cancel(boundCause)
		} else {
			cancel(context.Cause(bound))
		}
	}
	stop := context.AfterFunc(bound, cancelBound)
	if bound.Err() != nil {
		cancelBound()
	}
	return joined, func() { stop(); cancel(nil) }
}
