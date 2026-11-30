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
	// maxStreamsPendingClassify is MAX_STREAMS_PENDING_CLASSIFY: the
	// bidirectional streams classified at once on one connection.
	maxStreamsPendingClassify = 4
	// maxConnsPendingDelivery bounds each side's queue of views awaiting
	// accept, against an application that stops accepting.
	maxConnsPendingDelivery = 16
)

// defaultClassifyTimeout bounds the wait for a bidirectional stream's first
// byte. It is the classify timeout every Config starts from; see
// defaultConfig.
const defaultClassifyTimeout = 5 * time.Second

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

	libQ chan quicreuse.QUICConn
	ethQ chan *Conn

	// libMu serializes libp2p offers with listener detachment during the
	// shutdown sequence, so no view can be queued after Close drains libQ.
	// libListener is the listener handed out by the first
	// Libp2pTransport.Listen; libDone closes on detachment.
	libMu       sync.Mutex
	libListener *libp2pListener
	libDone     chan struct{}

	// startMu guards wired, started, ethEnabled, and libEnabled.
	// Libp2p() is strictly opt-in before Start(); Ethp2p() may be wired alone
	// for pure-ethp2p operation.
	startMu    sync.Mutex
	wired      side
	started    bool
	ethEnabled bool
	libEnabled bool
	ln         *quic.Listener

	// stopped is set by shutdown before ctx is cancelled. wgMu serializes
	// background wg.Go spawns (such as rejectUniAfterClose) with shutdown's
	// wg.Wait() so no goroutine can be added after Wait begins.
	stopped atomic.Bool
	wgMu    sync.RWMutex

	classifyTimeout time.Duration
	// wg tracks the accept loop and all dispatcher and classifier
	// goroutines. Shutdown joins them after raw.Close.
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
		libQ:            make(chan quicreuse.QUICConn, maxConnsPendingDelivery),
		ethQ:            make(chan *Conn, maxConnsPendingDelivery),
		libDone:         make(chan struct{}),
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
	if t.started && !t.libEnabled {
		panic("transport: Libp2p called after Start")
	}
	if !t.started {
		t.wired |= sideLibp2p
	}
	return &Libp2pTransport{t}
}

// Ethp2p returns the ethp2p transport. Must be called before [Endpoint.Start]
// unless running libp2p-only; calling it after a libp2p-only Start panics.
func (t *Endpoint) Ethp2p() *Ethp2pTransport {
	t.startMu.Lock()
	defer t.startMu.Unlock()
	if t.started && !t.ethEnabled {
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
	t.ethEnabled = t.wired&sideEthp2p != 0
	t.libEnabled = t.wired&sideLibp2p != 0
	ethEnabled, libEnabled := t.ethEnabled, t.libEnabled
	t.startMu.Unlock()

	ln, err := t.raw.Listen(t.handshaker.serverConfig(ethEnabled, libEnabled), t.config.quicConfig())
	if err != nil {
		return err
	}
	t.ln = ln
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

// offerLibp2p hands a libp2p view, or a legacy libp2p-only connection, to
// libQ. It releases the connection instead when libp2p has detached, or
// libQ is full.
func (t *Endpoint) offerLibp2p(c quicreuse.QUICConn) {
	t.libMu.Lock()
	queued, code, reason := false, appNoError, "unclaimed"
	if !t.libDetached() {
		select {
		case t.libQ <- c:
			queued = true
		default:
			code, reason = appFailure, "delivery queue full"
		}
	}
	t.libMu.Unlock()
	if !queued {
		_ = c.CloseWithError(code, reason)
	}
}

// detachLibp2p stops delivery to libp2p and releases the views it never
// accepted. It is idempotent and leaves ethp2p running.
func (t *Endpoint) detachLibp2p() {
	t.libMu.Lock()
	if t.libDetached() {
		t.libMu.Unlock()
		return
	}
	close(t.libDone)
	var queued []quicreuse.QUICConn
drain:
	for {
		select {
		case c := <-t.libQ:
			queued = append(queued, c)
		default:
			break drain
		}
	}
	t.libMu.Unlock()
	for _, c := range queued {
		_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
	}
}

// libDetached reports whether libp2p has detached: libDone, closed by
// detachLibp2p, is the state.
func (t *Endpoint) libDetached() bool {
	select {
	case <-t.libDone:
		return true
	default:
		return false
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
			t.offerLibp2p(raw)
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
				t.offerLibp2p(conn.libp2p())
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
