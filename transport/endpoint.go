package transport

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	"github.com/quic-go/quic-go"
)

const (
	// maxConnsPendingDelivery bounds each side's queue of views awaiting
	// accept, against an application that stops accepting.
	maxConnsPendingDelivery = 16
	// defaultClassifyTimeout bounds the wait for a bidirectional stream's first
	// byte when dual-protocol libp2p sharing is enabled.
	defaultClassifyTimeout = 5 * time.Second
)

type side uint32

const (
	sideLibp2p side = 1 << iota
	sideEthp2p
)

// Endpoint is a QUIC endpoint serving ethp2p and optionally libp2p.
// The application owns endpoint shutdown; ethp2p.Stack owns only its views.
// A closed transport cannot be restarted.
type Endpoint struct {
	raw        *quic.Transport
	handshaker *handshaker
	config     Config

	ctx    context.Context
	cancel context.CancelFunc

	ethQ chan *Conn
	lib  *libp2pState // nil unless Endpoint.Libp2p was wired before Start

	// startMu guards wired and started.
	// Libp2p() is strictly opt-in before Start(); Ethp2p() may be wired alone
	// for pure-ethp2p operation.
	startMu sync.Mutex
	wired   side
	started bool

	// stopped is set by shutdown before ctx is cancelled. wgMu serializes
	// background wg.Go spawns with shutdown's wg.Wait() so no goroutine can
	// be added after Wait begins.
	stopped atomic.Bool
	wgMu    sync.RWMutex

	classifyTimeout time.Duration
	// wg tracks the accept loop and any dual-view classifier goroutines.
	// Shutdown joins them after raw.Close.
	wg sync.WaitGroup
}

// NewEndpoint creates a QUIC endpoint using key for authentication and config
// for connection policy. Call [Endpoint.Ethp2p] (and optionally [Endpoint.Libp2p]
// for dual-protocol coexistence) before [Endpoint.Start].
// The caller remains responsible for closing packetConn.
func NewEndpoint(key *identity.PrivKey, packetConn net.PacketConn, config Config) (*Endpoint, error) {
	if key == nil {
		return nil, errNilKey
	}
	if packetConn == nil {
		return nil, errNilPacketConn
	}
	handshaker, err := newHandshaker(key)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	resetBytes, err := hkdf.Key(sha256.New, key.Bytes(), nil, "ethp2p stateless reset", 32)
	if err != nil {
		cancel()
		return nil, err
	}
	var resetKey quic.StatelessResetKey
	copy(resetKey[:], resetBytes)
	t := &Endpoint{
		raw:             &quic.Transport{Conn: packetConn, StatelessResetKey: &resetKey},
		handshaker:      handshaker,
		config:          config,
		ctx:             ctx,
		classifyTimeout: config.classifyTimeout,
		cancel:          cancel,
		ethQ:            make(chan *Conn, maxConnsPendingDelivery),
	}

	// ConnContext installs the per-connection identity slot that the verify
	// callback fills during the accept handshake and acceptLoop reads back.
	// It is not used for dialed connections, which own their slot locally.
	t.raw.ConnContext = func(ctx context.Context, _ *quic.ClientInfo) (context.Context, error) {
		return context.WithValue(ctx, remoteIdentityContextKey{}, &remoteIdentitySlot{}), nil
	}
	return t, nil
}

// Libp2p returns the opt-in transport to lend through
// quicreuse.ConnManager.LendTransport. Must be called before [Endpoint.Start]
// when libp2p coexistence is desired; calling it after a pure-ethp2p Start panics.
func (t *Endpoint) Libp2p() quicreuse.QUICTransport {
	t.startMu.Lock()
	defer t.startMu.Unlock()
	if t.started && t.wired&sideLibp2p == 0 {
		panic("transport: Libp2p called after Start")
	}
	if !t.started {
		t.wired |= sideLibp2p
		if t.lib == nil {
			t.lib = newLibp2pState()
		}
	}
	return &Libp2pTransport{t}
}

// Ethp2p returns the ethp2p transport. Must be called before [Endpoint.Start]
// unless running libp2p-only; calling it after a libp2p-only Start panics.
func (t *Endpoint) Ethp2p() *Ethp2pTransport {
	t.startMu.Lock()
	defer t.startMu.Unlock()
	if t.started && t.wired&sideEthp2p == 0 {
		panic("transport: Ethp2p called after Start")
	}
	if !t.started {
		t.wired |= sideEthp2p
	}
	return &Ethp2pTransport{t}
}

func (t *Endpoint) isLibEnabled() bool {
	t.startMu.Lock()
	defer t.startMu.Unlock()
	return t.wired&sideLibp2p != 0
}

// PeerID returns the local identity.
func (t *Endpoint) PeerID() identity.PeerID { return t.handshaker.peerID }

// Addr returns the local packet connection address.
func (t *Endpoint) Addr() net.Addr { return t.raw.Conn.LocalAddr() }

// Close stops listening, closes all connections, and waits for transport
// goroutines to exit. It does not close the supplied packet connection.
// Repeated calls are safe. The application owns this call on shutdown.
// [Libp2pTransport.Close] is a no-op.
func (t *Endpoint) Close() error { return t.shutdown() }

// Start begins listening once at least one view has been wired via
// [Endpoint.Ethp2p] or [Endpoint.Libp2p]. It may be called once; per the client
// choreography the application calls it once during startup and exits on error.
func (t *Endpoint) Start() error {
	t.startMu.Lock()
	if t.wired == 0 {
		t.startMu.Unlock()
		return errNotWired
	}
	if t.started {
		t.startMu.Unlock()
		return errAlreadyStarted
	}
	if t.stopped.Load() {
		t.startMu.Unlock()
		return ErrClosed
	}
	t.started = true
	ethEnabled, libEnabled := t.wired&sideEthp2p != 0, t.wired&sideLibp2p != 0
	t.startMu.Unlock()

	ln, err := t.raw.Listen(t.handshaker.serverConfig(ethEnabled, libEnabled), t.config.quicConfig())
	if err != nil {
		return err
	}
	t.wg.Go(func() { t.acceptLoop(ln, ethEnabled, libEnabled) })
	return nil
}

// spawnIfOpen adds a goroutine to wg unless shutdown has begun.
func (t *Endpoint) spawnIfOpen(fn func()) {
	t.wgMu.RLock()
	defer t.wgMu.RUnlock()
	if !t.stopped.Load() {
		t.wg.Go(fn)
	}
}

// offerEthp2p queues a new ethp2p view in ethQ. It releases the view
// instead when ethQ is full (Unspecified). libp2p delivery is independent.
func (t *Endpoint) offerEthp2p(c *Conn) {
	select {
	case t.ethQ <- c:
	default:
		c.CloseWithCode(wire.Unspecified)
	}
}

func (t *Endpoint) acceptLoop(ln *quic.Listener, ethEnabled, libEnabled bool) {
	for {
		raw, err := ln.Accept(t.ctx)
		if err != nil {
			return
		}

		state := raw.ConnectionState()
		switch state.TLS.NegotiatedProtocol {
		case AlpnLibp2p:
			if !libEnabled {
				_ = raw.CloseWithError(appFailure, "libp2p not enabled")
				continue
			}
			// peer is legacy: the libp2p view is the whole connection
			t.lib.offer(raw)
		case AlpnEthp2p:
			if !ethEnabled {
				_ = raw.CloseWithError(appFailure, "ethp2p not enabled")
				continue
			}
			conn := newConn(raw, t, acceptedPeerID(raw), libEnabled)
			if libEnabled {
				// Offer libp2p first: when ethp2p delivery is detached, the
				// ethp2p release below is the last one, so the raw close carries
				// Closing and the dialer observes a ConnClosedError with that code.
				t.lib.offer(newLibp2pConn(conn))
			}
			t.offerEthp2p(conn)
			conn.startDispatchers()
		default:
			_ = raw.CloseWithError(appFailure, "unsupported negotiated protocol")
		}
	}
}

// acceptedPeerID returns the peer identity authenticated during the accept
// handshake. An ethp2p_0 connection always has one, because the ALPN could only
// be negotiated after the verify callback accepted the peer's certificate.
func acceptedPeerID(raw *quic.Conn) identity.PeerID {
	return raw.Context().Value(remoteIdentityContextKey{}).(*remoteIdentitySlot).pubKey.PeerID()
}

// shutdown cancels transport waits and closes the endpoint before joining
// its goroutines. Closing the endpoint unblocks stream acceptance and
// classification on every connection, including views still queued for delivery.
func (t *Endpoint) shutdown() error {
	t.stopped.Store(true)
	t.cancel()
	err := t.raw.Close()
	t.wgMu.Lock()
	t.wgMu.Unlock()
	t.wg.Wait()
	return err
}
