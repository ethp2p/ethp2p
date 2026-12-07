// Package transport provides an authenticated QUIC endpoint for ethp2p with
// optional stock go-libp2p coexistence over shared UDP sockets and connections.
package transport

import (
	"cmp"
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	maxPendingAccepts      = 16
	defaultClassifyTimeout = 5 * time.Second
)

// Endpoint is a QUIC endpoint serving native ethp2p and optional dual-mode
// libp2p connections on one [net.PacketConn]. The caller owns [Endpoint.Close]
// and closing pc.
type Endpoint struct {
	raw             *quic.Transport
	handshaker      *handshaker
	config          Config
	ethALPNs        []string
	classifyTimeout time.Duration
	ctx             context.Context
	cancel          context.CancelFunc
	ethQ            chan *Conn

	startMu          sync.Mutex
	started          bool
	lib              *libp2pState
	libEnabled       atomic.Bool
	nativeAtCapacity atomic.Bool

	stopped   atomic.Bool
	connsMu   sync.Mutex
	conns     map[*Conn]struct{}
	wgMu      sync.RWMutex
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// NewEndpoint creates a QUIC endpoint authenticated with key over pc using cfg.
// Call [Endpoint.EnableLibp2p] before [Endpoint.Start] for dual-protocol mode.
func NewEndpoint(key *identity.PrivKey, pc net.PacketConn, cfg Config) (*Endpoint, error) {
	if key == nil {
		return nil, errNilKey
	}
	if pc == nil {
		return nil, errNilPacketConn
	}
	hs, err := newHandshaker(key)
	if err != nil {
		return nil, err
	}
	resetBytes, err := hkdf.Key(sha256.New, key.Bytes(), nil, "ethp2p stateless reset", 32)
	if err != nil {
		return nil, err
	}
	var resetKey quic.StatelessResetKey
	copy(resetKey[:], resetBytes)

	ctx, cancel := context.WithCancel(context.Background())
	ep := &Endpoint{
		raw: &quic.Transport{
			Conn:              pc,
			StatelessResetKey: &resetKey,
			ConnContext: func(ctx context.Context, _ *quic.ClientInfo) (context.Context, error) {
				return context.WithValue(ctx, remoteIdentityContextKey{}, &remoteIdentitySlot{}), nil
			},
		},
		handshaker:      hs,
		config:          cfg,
		ethALPNs:        cfg.ethALPNs(),
		classifyTimeout: cmp.Or(cfg.classifyTimeout, defaultClassifyTimeout),
		ctx:             ctx,
		cancel:          cancel,
		ethQ:            make(chan *Conn, maxPendingAccepts),
		conns:           make(map[*Conn]struct{}),
	}
	return ep, nil
}

// EnableLibp2p enables dual-protocol libp2p coexistence on e and returns the
// libp2p transport adapter. It must be called before [Endpoint.Start].
func (e *Endpoint) EnableLibp2p() *Libp2pTransport {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	if e.started && e.lib == nil {
		panic("transport: EnableLibp2p called after Start")
	}
	if e.lib == nil {
		e.lib = &libp2pState{ep: e, queue: make(chan Libp2pConn, maxPendingAccepts), done: make(chan struct{})}
		e.libEnabled.Store(true)
	}
	return &Libp2pTransport{endpoint: e}
}

// Start begins listening for incoming QUIC connections. It may be called once.
func (e *Endpoint) Start() error {
	e.startMu.Lock()
	if e.started {
		e.startMu.Unlock()
		return errAlreadyStarted
	}
	if e.stopped.Load() {
		e.startMu.Unlock()
		return ErrClosed
	}
	e.started = true
	e.startMu.Unlock()

	ln, err := e.raw.Listen(e.handshaker.serverConfig(e.serverALPNs, e.config.KeyExchange()), e.config.quicConfig())
	if err != nil {
		return err
	}
	e.wgMu.RLock()
	if e.stopped.Load() {
		e.wgMu.RUnlock()
		_ = ln.Close()
		return ErrClosed
	}
	e.wg.Go(func() { e.acceptLoop(ln) })
	e.wgMu.RUnlock()
	return nil
}

// Close stops listening, closes all connections, and joins all endpoint
// goroutines. It does not close the caller's [net.PacketConn].
func (e *Endpoint) Close() error {
	e.closeOnce.Do(func() {
		e.stopped.Store(true)
		e.cancel()
		e.cancelLiveConns()
		e.closeErr = e.raw.Close()
		e.wgMu.Lock()
		//nolint:staticcheck // SA2001: barrier waiting for in-flight wg.Add calls before wg.Wait.
		e.wgMu.Unlock()
		e.wg.Wait()
		for {
			select {
			case c := <-e.ethQ:
				_ = c.CloseWithCode(wire.Closing)
			default:
				if e.libEnabled.Load() {
					e.lib.detach()
				}
				return
			}
		}
	})
	return e.closeErr
}

// PeerID returns the local authenticated identity.
func (e *Endpoint) PeerID() identity.PeerID { return e.handshaker.peerID }

// Addr returns the local address of the underlying packet connection.
func (e *Endpoint) Addr() net.Addr { return e.raw.Conn.LocalAddr() }

// SetNativeAtCapacity toggles ALPN-time capacity decline in dual mode so
// inbound handshakes and [Libp2pTransport.Dial] negotiate plain [AlpnLibp2p].
func (e *Endpoint) SetNativeAtCapacity(atCap bool) { e.nativeAtCapacity.Store(atCap) }

// Accept waits for the next native ethp2p connection. Returns [ErrClosed]
// after [Endpoint.Close].
func (e *Endpoint) Accept(ctx context.Context) (*Conn, error) {
	select {
	case c := <-e.ethQ:
		if e.ctx.Err() != nil {
			_ = c.CloseWithCode(wire.Closing)
			return nil, ErrClosed
		}
		return c, nil
	case <-e.ctx.Done():
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Dial connects to addr and authenticates the peer (pinning expected when
// non-empty). If the peer negotiates [AlpnLibp2p], Dial offers the connection
// to libp2p (when enabled) and returns [ErrDialLegacyPeer].
func (e *Endpoint) Dial(ctx context.Context, addr net.Addr, expected identity.PeerID) (*Conn, error) {
	libEnabled := e.libEnabled.Load()
	protos := e.ethALPNs
	if libEnabled {
		protos = append(slices.Clone(protos), AlpnLibp2p)
	}
	var slot remoteIdentitySlot
	raw, release, err := e.dialRaw(ctx, addr, e.handshaker.connConfig(&slot, expected, protos, libEnabled))
	if err != nil {
		return nil, ConnError(err)
	}
	defer release()

	alpn := raw.ConnectionState().TLS.NegotiatedProtocol
	if alpn == AlpnLibp2p {
		if libEnabled {
			e.lib.offer(raw)
		} else {
			_ = raw.CloseWithError(appNoError, "legacy peer")
		}
		return nil, ErrDialLegacyPeer
	}
	profile, ok := profileFromALPN(alpn)
	if !ok || slot.pubKey == nil {
		_ = raw.CloseWithError(appFailure, "unsupported negotiated protocol")
		return nil, fmt.Errorf("unsupported negotiated protocol %q", alpn)
	}
	conn := e.attachConn(raw, slot.pubKey.PeerID(), profile, true, false)
	return conn, nil
}

func (e *Endpoint) serverALPNs() []string {
	if !e.libEnabled.Load() {
		return e.ethALPNs
	}
	if e.nativeAtCapacity.Load() {
		return []string{AlpnLibp2p}
	}
	return append(slices.Clone(e.ethALPNs), AlpnLibp2p)
}

func (e *Endpoint) dialRaw(ctx context.Context, addr net.Addr, tlsConf *tls.Config) (*quic.Conn, func(), error) {
	e.wgMu.RLock()
	if e.stopped.Load() {
		e.wgMu.RUnlock()
		return nil, nil, ErrClosed
	}
	e.wg.Add(1)
	e.wgMu.RUnlock()

	if len(tlsConf.NextProtos) != 1 || tlsConf.NextProtos[0] != AlpnLibp2p {
		e.config.KeyExchange().configureTLS(tlsConf, slices.Contains(tlsConf.NextProtos, AlpnLibp2p))
	}
	raw, err := e.raw.Dial(ctx, addr, tlsConf, e.config.quicConfig())
	if err != nil {
		e.wg.Done()
		if e.ctx.Err() != nil {
			return nil, nil, ErrClosed
		}
		return nil, nil, err
	}
	if e.ctx.Err() != nil {
		_ = raw.CloseWithError(appNoError, "closing")
		e.wg.Done()
		return nil, nil, ErrClosed
	}
	return raw, e.wg.Done, nil
}

func (e *Endpoint) attachConn(raw *quic.Conn, remote identity.PeerID, profile Profile, outbound, waitReady bool) *Conn {
	conn := newConn(raw, e, remote, profile, outbound, e.libEnabled.Load(), waitReady)
	conn.startPrefix()
	return conn
}

func (e *Endpoint) enqueueConn(raw *quic.Conn, remote identity.PeerID, profile Profile, outbound, waitReady bool) (*Conn, bool) {
	conn := newConn(raw, e, remote, profile, outbound, e.libEnabled.Load(), waitReady)
	select {
	case e.ethQ <- conn:
	default:
		_ = conn.CloseWithCode(wire.Unspecified)
		return nil, false
	}
	conn.startPrefix()
	return conn, true
}

func (e *Endpoint) acceptLoop(ln *quic.Listener) {
	for {
		raw, err := ln.Accept(e.ctx)
		if err != nil {
			return
		}
		switch alpn := raw.ConnectionState().TLS.NegotiatedProtocol; alpn {
		case AlpnLibp2p:
			if !e.libEnabled.Load() {
				_ = raw.CloseWithError(appFailure, "libp2p not enabled")
				continue
			}
			e.lib.offer(raw)
		case AlpnEthp2pPrefix, AlpnEthp2pDir:
			profile, _ := profileFromALPN(alpn)
			slot := raw.Context().Value(remoteIdentityContextKey{}).(*remoteIdentitySlot)
			if slot.pubKey == nil {
				_ = raw.CloseWithError(appFailure, "secp256k1 identity required")
				continue
			}
			e.enqueueConn(raw, slot.pubKey.PeerID(), profile, false, false)
		default:
			_ = raw.CloseWithError(appFailure, "unsupported negotiated protocol")
		}
	}
}
