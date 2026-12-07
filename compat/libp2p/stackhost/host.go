// Package stackhost adapts a native ethp2p registration to libp2p's host API.
// Both peers must use this facade on the same ethp2p protocol over ProfilePrefix.
// Register discovery-sensitive handlers before connecting so peers learn their
// protocol IDs in the admission announcement.
package stackhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

var (
	errClosed               = errors.New("stackhost: closed")
	errNotRegistered        = errors.New("stackhost: peer did not register the native host protocol")
	errProtocolNotSupported = errors.New("stackhost: peer does not support offered protocols")
)

// Host exposes a single native Stack registration as a libp2p host.
// The caller owns the stack, endpoint, and accept loop (for example ethp2p.Serve).
type Host struct {
	stack           *ethp2p.Stack
	reg             *ethp2p.Registration
	net             *stackNetwork
	mux             streamMux
	store           peerstore.Peerstore
	bus             *hostBus
	protocolUpdates event.Emitter

	mu      sync.Mutex
	started bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	close   func() error
}

var _ host.Host = (*Host)(nil)

// New reserves proto before the stack's first Accept, Serve, or Dial. The
// stack must enable events and this host must be the sole reader of NextEvent.
func New(stack *ethp2p.Stack, proto wire.Protocol) (*Host, error) {
	if stack == nil {
		return nil, errors.New("stackhost: nil stack")
	}
	probe, cancelProbe := context.WithCancel(context.Background())
	cancelProbe()
	if _, err := stack.NextEvent(probe); !errors.Is(err, context.Canceled) {
		if err == nil {
			return nil, ethp2p.ErrAlreadyActive
		}
		return nil, err
	}
	reg, err := stack.RegisterBidi(proto)
	if err != nil {
		return nil, err
	}
	store, err := newPeerstore(stack)
	if err != nil {
		_ = reg.Close()
		return nil, err
	}
	bus := newHostBus()
	updates, err := bus.Emitter(new(event.EvtPeerProtocolsUpdated))
	if err != nil {
		_ = reg.Close()
		_ = store.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &Host{stack: stack, reg: reg, store: store, bus: bus, protocolUpdates: updates, ctx: ctx, cancel: cancel}
	h.net = &stackNetwork{
		host: h, peers: make(map[peer.ID]*conn), notifiees: make(map[network.Notifiee]struct{}),
		changed: make(chan struct{}),
	}
	h.close = sync.OnceValue(func() error {
		h.mu.Lock()
		h.cancel()
		h.mu.Unlock()
		regErr := h.reg.Close()
		h.bus.close()
		h.wg.Wait()
		return errors.Join(regErr, h.protocolUpdates.Close(), h.store.Close())
	})
	return h, nil
}

// Start runs the facade until ctx is cancelled, the stack closes, or Close
// is called. Call Start before making connections through the facade.
func (h *Host) Start(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return errClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.started {
		return nil
	}
	h.started = true
	stop := context.AfterFunc(ctx, h.cancel)
	h.wg.Go(func() {
		defer stop()
		h.run()
	})
	return nil
}

// Close stops the registration's routes and joins its workers. Stream handlers
// must return when stream I/O is interrupted. Call Close outside handlers and
// notifiees.
func (h *Host) Close() error { return h.close() }

func (h *Host) ID() peer.ID                      { return peer.ID(h.stack.PeerID()) }
func (h *Host) Peerstore() peerstore.Peerstore   { return h.store }
func (h *Host) Addrs() []ma.Multiaddr            { return recordAddrs(h.stack.LocalRecord()) }
func (h *Host) Network() network.Network         { return h.net }
func (h *Host) Mux() protocol.Switch             { return &h.mux }
func (h *Host) ConnManager() connmgr.ConnManager { return connmgr.NullConnMgr{} }
func (h *Host) EventBus() event.Bus              { return h.bus }

func (h *Host) Connect(ctx context.Context, pi peer.AddrInfo) error {
	h.store.AddAddrs(pi.ID, pi.Addrs, peerstore.TempAddrTTL)
	_, err := h.net.DialPeer(ctx, pi.ID)
	return err
}

func (h *Host) SetStreamHandler(id protocol.ID, handler network.StreamHandler) {
	h.SetStreamHandlerMatch(id, nil, handler)
}

func (h *Host) SetStreamHandlerMatch(id protocol.ID, match func(protocol.ID) bool, handler network.StreamHandler) {
	h.mux.AddHandlerWithFunc(id, match, func(id protocol.ID, rwc io.ReadWriteCloser) error {
		s := rwc.(network.Stream)
		_ = s.SetProtocol(id)
		handler(s)
		return nil
	})
}

func (h *Host) RemoveStreamHandler(id protocol.ID) { h.mux.RemoveHandler(id) }

// NewStream opens a bidirectional stream to p. When ids is non-empty and the
// peer has announced its protocol inventory for the current connection
// generation, NewStream selects the first offered protocol present in that
// inventory and fails if the intersection is empty. Before the announcement
// arrives it falls back to ids[0]. An empty offer opens a stream for the
// remote Network's unscoped stream handler.
func (h *Host) NewStream(ctx context.Context, p peer.ID, ids ...protocol.ID) (network.Stream, error) {
	for _, id := range ids {
		if len(id) > maxProtocolLen {
			return nil, errProtocolLength
		}
	}
	c, err := h.net.DialPeer(ctx, p)
	if err != nil {
		return nil, err
	}
	cc := c.(*conn)
	id, err := cc.selectProtocol(ids)
	if err != nil {
		return nil, err
	}
	return cc.open(ctx, id)
}

// Both a committed snapshot and a Registration handle are required. Stack's
// event ring can discard old entries, so reconcile against live generations
// when either source wakes us. A late close is just another wakeup.
func (h *Host) run() {
	defer h.cancel()
	defer h.net.reconcile(nil, nil)
	events := make(chan struct{}, 1)
	routes := make(chan *ethp2p.Peer)
	h.wg.Go(func() {
		for {
			_, err := h.stack.NextEvent(h.ctx)
			if err != nil {
				h.cancel()
				return
			}
			select {
			case events <- struct{}{}:
			default:
			}
		}
	})
	h.wg.Go(func() {
		for {
			p, err := h.reg.AcceptPeer(h.ctx)
			if err != nil {
				h.cancel()
				return
			}
			select {
			case routes <- p:
			case <-h.ctx.Done():
				p.Stop()
				return
			}
		}
	})

	handles := make(map[ethp2p.ConnID]*ethp2p.Peer)
	defer func() {
		for _, p := range handles {
			p.Stop()
		}
	}()
	for h.ctx.Err() == nil {
		select {
		case <-h.ctx.Done():
			return
		case <-events:
		case p := <-routes:
			handles[p.ConnID()] = p
		}
		h.net.reconcile(h.stack.Peers(), handles)
	}
}

func (h *Host) active(ctx context.Context) (context.Context, func(), error) {
	h.mu.Lock()
	started := h.started
	h.mu.Unlock()
	if !started {
		return nil, nil, errors.New("stackhost: call Start before dialing")
	}
	bound, cleanup := ctxjoin.Join(ctx, h.ctx)
	if err := bound.Err(); err != nil {
		cleanup()
		return nil, nil, err
	}
	return bound, cleanup, nil
}

type muxEntry struct {
	id      protocol.ID
	match   func(protocol.ID) bool
	handler protocol.HandlerFunc
}

type streamMux struct {
	mu      sync.RWMutex
	entries []muxEntry // immutable after publication so matching can call user predicates unlocked
}

func (m *streamMux) AddHandler(id protocol.ID, handler protocol.HandlerFunc) {
	m.AddHandlerWithFunc(id, nil, handler)
}

func (m *streamMux) AddHandlerWithFunc(id protocol.ID, match func(protocol.ID) bool, handler protocol.HandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := slices.Clone(m.entries)
	i := indexHandler(entries, id)
	entry := muxEntry{id: id, match: match, handler: handler}
	if i == -1 {
		m.entries = append(entries, entry)
	} else {
		entries[i] = entry
		m.entries = entries
	}
}

func indexHandler(entries []muxEntry, id protocol.ID) int {
	return slices.IndexFunc(entries, func(e muxEntry) bool { return e.id == id })
}

func (m *streamMux) RemoveHandler(id protocol.ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i := indexHandler(m.entries, id); i >= 0 {
		m.entries = slices.Delete(slices.Clone(m.entries), i, i+1)
	}
}

func (m *streamMux) Protocols() []protocol.ID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]protocol.ID, 0, len(m.entries))
	for _, e := range m.entries {
		ids = append(ids, e.id)
	}
	return ids
}

func (m *streamMux) Negotiate(s io.ReadWriteCloser) (protocol.ID, protocol.HandlerFunc, error) {
	id, err := readProtocol(s)
	if err != nil {
		return "", nil, err
	}
	if handler := m.handler(id); handler != nil {
		return id, handler, nil
	}
	return id, nil, fmt.Errorf("stackhost: no handler for %q", id)
}

func (m *streamMux) handler(id protocol.ID) protocol.HandlerFunc {
	m.mu.RLock()
	entries := m.entries
	m.mu.RUnlock()
	for _, e := range entries {
		if e.match == nil && e.id == id || e.match != nil && e.match(id) {
			return e.handler
		}
	}
	return nil
}

func (m *streamMux) Handle(s io.ReadWriteCloser) error {
	id, handler, err := m.Negotiate(s)
	if err != nil {
		return err
	}
	return handler(id, s)
}
