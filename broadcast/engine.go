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

const engineCmdCap = 128

// EngineConfig holds configuration for an Engine.
type EngineConfig struct {
	Observer Observer
}

// Engine manages broadcast channels, peer lifecycles, and routing via a
// single-goroutine typed actor. Its maps belong exclusively to run().
type Engine struct {
	config EngineConfig

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	cmds chan engineCmd

	channels  map[ChannelID]*channelHandle
	peers     map[identity.PeerID]*PeerConn // handshook peers keyed by ID
	livePeers map[*PeerConn]struct{}        // all started PeerConns until cmdPeerGone
}

// NewEngine constructs an Engine and starts its actor loop immediately.
func NewEngine(config EngineConfig) *Engine {
	if config.Observer == nil {
		config.Observer = NoOpObserver{}
	}
	ctx, cancel := context.WithCancel(context.Background())

	e := &Engine{
		config:    config,
		cmds:      make(chan engineCmd, engineCmdCap),
		channels:  make(map[ChannelID]*channelHandle),
		peers:     make(map[identity.PeerID]*PeerConn),
		livePeers: make(map[*PeerConn]struct{}),
		ctx:       ctx,
		cancel:    cancel,
	}
	e.wg.Go(e.run)
	return e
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
		if !e.sendCmd(bound.Done(), cmdPeerUp{peer: peer}) {
			peer.Close(wire.Closing)
			if e.ctx.Err() != nil {
				return ErrEngineClosed
			}
			return ctx.Err()
		}
	}
}

func (e *Engine) sendCmd(stop <-chan struct{}, cmd engineCmd) bool {
	select {
	case e.cmds <- cmd:
		return true
	case <-stop:
		return false
	case <-e.ctx.Done():
		return false
	}
}

// Close stops the engine, closes all active broadcast bindings, and waits for
// all engine, peer, and channel goroutines to exit. Idempotent.
func (e *Engine) Close() error {
	e.cancel()
	e.wg.Wait()
	return nil
}

// DropChannel unregisters a channel from the engine.
func (e *Engine) DropChannel(id ChannelID) {
	e.sendCmd(nil, cmdDropChannel{id: id})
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

type engineCmd interface {
	engineCmd()
}

type cmdAttachChannel struct {
	id     ChannelID
	handle *channelHandle
	start  func()
	reply  chan error
}

type cmdDropChannel struct {
	id ChannelID
}

type cmdPeerUp struct {
	peer *ethp2p.Peer
}

type cmdPeerReady struct {
	peer     *PeerConn
	channels []ChannelID
}

type cmdPeerSub struct {
	peer      *PeerConn
	channelID ChannelID
}

type cmdPeerUnsub struct {
	peer      *PeerConn
	channelID ChannelID
}

type cmdPeerGone struct {
	peer  *PeerConn
	cause error
}

// cmdInspectPeers is used by tests to query active PeerConns without locks.
type cmdInspectPeers struct {
	reply chan []*PeerConn
}

func (cmdAttachChannel) engineCmd() {}
func (cmdDropChannel) engineCmd()   {}
func (cmdPeerUp) engineCmd()        {}
func (cmdPeerReady) engineCmd()     {}
func (cmdPeerSub) engineCmd()       {}
func (cmdPeerUnsub) engineCmd()     {}
func (cmdPeerGone) engineCmd()      {}
func (cmdInspectPeers) engineCmd()  {}

func (e *Engine) run() {
	for {
		select {
		case <-e.ctx.Done():
			e.shutdown()
			return
		case cmd := <-e.cmds:
			e.handleCmd(cmd)
		}
	}
}

func (e *Engine) handleCmd(cmd engineCmd) {
	switch c := cmd.(type) {
	case cmdAttachChannel:
		err := e.addChannel(c.id, c.handle, c.start)
		c.reply <- err
	case cmdDropChannel:
		e.removeChannel(c.id)
	case cmdPeerUp:
		e.bindPeer(c.peer)
	case cmdPeerReady:
		e.handlePeerHandshake(c.peer, c.channels)
	case cmdPeerSub:
		e.peerSubscribed(c.peer, c.channelID)
	case cmdPeerUnsub:
		e.peerUnsubscribed(c.peer, c.channelID)
	case cmdPeerGone:
		e.handlePeerGone(c.peer, c.cause)
	case cmdInspectPeers:
		c.reply <- slices.Collect(maps.Keys(e.livePeers))
	}
}

func (e *Engine) addChannel(id ChannelID, h *channelHandle, start func()) error {
	if _, ok := e.channels[id]; ok {
		e.config.Observer.OnChannelAttached(id, ErrChannelExists)
		return ErrChannelExists
	}
	e.channels[id] = h
	if start != nil {
		start()
	}
	e.config.Observer.OnChannelAttached(id, nil)

	// Bind any existing peers that had already declared this channel during
	// handshake, and notify all peers of our new subscription.
	for _, p := range e.peers {
		if _, ok := p.subs[id]; ok {
			e.enrolPeerToChannel(p, id)
		}
		p.sendCmd(e.ctx.Done(), cmdAnnounceChannel{id: id, present: true})
	}
	return nil
}

func (e *Engine) removeChannel(id ChannelID) {
	if _, ok := e.channels[id]; !ok {
		return
	}
	for _, p := range e.peers {
		p.sendCmd(e.ctx.Done(), cmdUnbindChannel{id: id})
		p.sendCmd(e.ctx.Done(), cmdAnnounceChannel{id: id, present: false})
	}
	delete(e.channels, id)
	e.config.Observer.OnChannelDropped(id)
}

func (e *Engine) peerSubscribed(p *PeerConn, id ChannelID) {
	if e.peers[p.id] != p {
		return
	}
	if _, subscribed := p.subs[id]; subscribed {
		return
	}
	p.subs[id] = struct{}{}
	e.enrolPeerToChannel(p, id)
	e.config.Observer.OnPeerSubscribed(p.id, id)
}

func (e *Engine) peerUnsubscribed(p *PeerConn, id ChannelID) {
	if e.peers[p.id] != p {
		return
	}
	if _, subscribed := p.subs[id]; !subscribed {
		return
	}
	delete(p.subs, id)
	e.unenrolPeerFromChannel(p, id)
	e.config.Observer.OnPeerUnsubscribed(p.id, id)
}

func (e *Engine) bindPeer(peer *ethp2p.Peer) *PeerConn {
	if peer.Context().Err() != nil {
		return nil
	}
	p := newPeerConn(e, peer.Context(), peer.ID(), peer)
	p.announced = slices.Collect(maps.Keys(e.channels))
	e.livePeers[p] = struct{}{}
	p.startOn(&e.wg)
	return p
}

func (e *Engine) handlePeerHandshake(p *PeerConn, channels []ChannelID) {
	if p.ctx.Err() != nil {
		return
	}
	if e.livePeers != nil {
		if _, live := e.livePeers[p]; !live {
			return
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

	// Send HandshakeAck BEFORE enrolling p into any Channel.inbox so p.cmds
	// always establishes st.handshook and initial channels before any session open
	// or channel change arrives on p.cmds.
	localChannels := slices.Collect(maps.Keys(e.channels))
	p.sendCmd(e.ctx.Done(), cmdHandshakeAck{
		channels:      bound,
		localChannels: localChannels,
	})

	for channelID := range subs {
		e.enrolPeerToChannel(p, channelID)
	}
	e.config.Observer.OnPeerHandshook(p.id, channels)
	for _, channelID := range channels {
		e.config.Observer.OnPeerSubscribed(p.id, channelID)
	}
}

func (e *Engine) handlePeerGone(p *PeerConn, cause error) {
	delete(e.livePeers, p)
	e.removePeer(p)
	e.config.Observer.OnPeerGone(p.id, cause)
}

// removePeer unenrols p from its channels if it is the current binding for
// its ID: a binding may finish after a reconnect has already installed a new
// PeerConn for the same authenticated ID.
func (e *Engine) removePeer(p *PeerConn) {
	if e.peers[p.id] != p {
		return
	}
	delete(e.peers, p.id)
	for channelID := range p.subs {
		e.unenrolPeerFromChannel(p, channelID)
	}
}

func (e *Engine) enrolPeerToChannel(p *PeerConn, channelID ChannelID) {
	h, ok := e.channels[channelID]
	if !ok {
		return
	}
	p.sendCmd(e.ctx.Done(), cmdBindChannel{id: channelID, handle: h})
	select {
	case h.inbox <- channelPeerChange{peerID: p.id, peerRef: p}:
	case <-h.done:
	case <-e.ctx.Done():
	}
}

func (e *Engine) unenrolPeerFromChannel(p *PeerConn, channelID ChannelID) {
	p.sendCmd(e.ctx.Done(), cmdUnbindChannel{id: channelID})
	if h := e.channels[channelID]; h != nil {
		select {
		case h.inbox <- channelPeerChange{peerID: p.id}:
		case <-h.done:
		case <-e.ctx.Done():
		}
	}
}

func (e *Engine) shutdown() {
	// Drain any queued but unstarted PeerConns so their stack handles release.
	for {
		select {
		case cmd := <-e.cmds:
			if up, ok := cmd.(cmdPeerUp); ok && up.peer != nil {
				up.peer.Close(wire.Closing)
			}
		default:
			goto closedCmds
		}
	}
closedCmds:
	for p := range e.livePeers {
		if p.handle != nil {
			p.handle.Close(wire.Closing)
		}
		p.cancel(nil)
	}
	for _, h := range e.channels {
		<-h.done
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
