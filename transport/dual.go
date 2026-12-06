package transport

import (
	"cmp"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Libp2pListener accepts inbound libp2p connections from a shared [Endpoint].
type Libp2pListener interface {
	Accept(ctx context.Context) (Libp2pConn, error)
	Close() error
	Addr() net.Addr
}

// Libp2pConn is the libp2p view of a QUIC connection on a shared [Endpoint].
// Plain libp2p connections satisfy it via *quic.Conn; dual connections expose
// an asymmetric view whose CloseWithError ends only the libp2p side.
type Libp2pConn interface {
	AcceptStream(ctx context.Context) (*quic.Stream, error)
	OpenStreamSync(ctx context.Context) (*quic.Stream, error)
	CloseWithError(code quic.ApplicationErrorCode, reason string) error
	ConnectionState() quic.ConnectionState
	Context() context.Context
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
}

var (
	_ Libp2pListener = (*libp2pState)(nil)
	_ Libp2pConn     = (*libp2pConn)(nil)
	_ Libp2pConn     = (*quic.Conn)(nil)
)

// Libp2pTransport exposes the libp2p view of a dual-protocol [Endpoint].
type Libp2pTransport struct{ endpoint *Endpoint }

// PeerID returns the local authenticated identity.
func (t *Libp2pTransport) PeerID() identity.PeerID { return t.endpoint.PeerID() }

// Listen returns the single-use libp2p listener for the endpoint.
func (t *Libp2pTransport) Listen() (Libp2pListener, error) {
	if t.endpoint.stopped.Load() {
		return nil, ErrClosed
	}
	return t.endpoint.lib.listen()
}

// Dial opens a QUIC connection to addr using tlsConf. At native capacity it
// negotiates plain [AlpnLibp2p]; otherwise it offers configured ethp2p ALPNs
// first and waits for native [Conn.ReleaseLibp2p] before returning [Libp2pConn].
func (t *Libp2pTransport) Dial(ctx context.Context, addr net.Addr, tlsConf *tls.Config) (Libp2pConn, error) {
	if tlsConf == nil {
		return nil, errNilTLSConfig
	}
	e := t.endpoint
	atCap := e.nativeAtCapacity.Load()
	var (
		slot    remoteIdentitySlot
		dialTLS *tls.Config
	)
	if atCap {
		dialTLS = tlsConf.Clone()
		dialTLS.SessionTicketsDisabled = true
		dialTLS.NextProtos = []string{AlpnLibp2p}
	} else {
		dialTLS = libp2pDialConfig(tlsConf, &slot, append(slices.Clone(e.ethALPNs), AlpnLibp2p))
	}
	raw, release, err := e.dialRaw(ctx, addr, dialTLS)
	if err != nil {
		return nil, err
	}
	defer release()

	alpn := raw.ConnectionState().TLS.NegotiatedProtocol
	if alpn == AlpnLibp2p {
		return raw, nil
	}
	profile, ok := profileFromALPN(alpn)
	if atCap || !ok {
		_ = raw.CloseWithError(appFailure, "unsupported negotiated protocol")
		return nil, fmt.Errorf("unsupported negotiated protocol %q", alpn)
	}
	if slot.err != nil || slot.pubKey == nil {
		_ = raw.CloseWithError(appFailure, "invalid identity")
		return nil, cmp.Or(slot.err, errInvalidSig)
	}
	conn, ok := e.enqueueConn(raw, slot.pubKey.PeerID(), profile, true, true)
	if !ok {
		return nil, &ConnClosedError{Code: wire.Unspecified}
	}
	select {
	case released := <-conn.dual.libReady:
		if released && conn.ctx.Err() == nil && conn.dual.libp2pCtx.Err() == nil {
			return (*libp2pConn)(conn), nil
		}
		return nil, conn.errOrView(ErrConnClosed)
	case <-conn.ctx.Done():
		return nil, conn.errOrView(context.Cause(conn.ctx))
	case <-e.ctx.Done():
		return nil, ErrClosed
	case <-ctx.Done():
		conn.dual.abort()
		conn.dual.closeLibp2p(conn)
		return nil, ctx.Err()
	}
}

// Close is a no-op; the caller owns [Endpoint.Close].
func (*Libp2pTransport) Close() error { return nil }

type libp2pState struct {
	ep       *Endpoint
	queue    chan Libp2pConn
	done     chan struct{}
	mu       sync.Mutex
	listened bool
	detached atomic.Bool
}

func (s *libp2pState) listen() (Libp2pListener, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.detached.Load() || s.ep.stopped.Load() {
		return nil, ErrClosed
	}
	if s.listened {
		return nil, errAlreadyListening
	}
	s.listened = true
	return s, nil
}

func (s *libp2pState) offer(c Libp2pConn) {
	s.mu.Lock()
	queued, code, reason := false, appNoError, "unclaimed"
	if !s.detached.Load() {
		select {
		case s.queue <- c:
			queued = true
		default:
			code, reason = appFailure, "delivery queue full"
		}
	}
	s.mu.Unlock()
	if !queued {
		_ = c.CloseWithError(code, reason)
	}
}

func (s *libp2pState) detach() {
	s.mu.Lock()
	if s.detached.Swap(true) {
		s.mu.Unlock()
		return
	}
	close(s.done)
	var queued []Libp2pConn
	for {
		select {
		case c := <-s.queue:
			queued = append(queued, c)
		default:
			s.mu.Unlock()
			for _, c := range queued {
				_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
			}
			return
		}
	}
}

func (s *libp2pState) Accept(ctx context.Context) (Libp2pConn, error) {
	for {
		select {
		case c := <-s.queue:
			if s.ep.ctx.Err() != nil || s.detached.Load() {
				_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
				return nil, ErrClosed
			}
			if c.Context().Err() != nil {
				continue
			}
			return c, nil
		case <-s.done:
			return nil, ErrClosed
		case <-s.ep.ctx.Done():
			return nil, ErrClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *libp2pState) Close() error   { s.detach(); return nil }
func (s *libp2pState) Addr() net.Addr { return s.ep.Addr() }

type dualView struct {
	libp2pCtx    context.Context
	cancelLibp2p context.CancelCauseFunc
	prefix       *prefixRouter // nil in ProfileDirection mode
	pubOnce      sync.Once
	drainOnce    sync.Once
	libReady     chan bool // non-nil only for outbound Libp2pTransport.Dial
}

func newDualView(raw *quic.Conn, profile Profile, waitReady bool) *dualView {
	libp2pCtx, cancelLibp2p := context.WithCancelCause(raw.Context())
	d := &dualView{libp2pCtx: libp2pCtx, cancelLibp2p: cancelLibp2p}
	if waitReady {
		d.libReady = make(chan bool, 1)
	}
	if profile == ProfilePrefix {
		d.prefix = newPrefixRouter()
	}
	return d
}

func (d *dualView) release(c *Conn) {
	d.pubOnce.Do(func() {
		ok := c.ctx.Err() == nil
		if d.libReady != nil {
			d.libReady <- ok
			return
		}
		if ok {
			c.ep.lib.offer((*libp2pConn)(c))
		}
	})
}

func (d *dualView) abort() {
	d.pubOnce.Do(func() {
		if d.libReady != nil {
			d.libReady <- false
		}
	})
}

func (d *dualView) closeLibp2p(c *Conn) {
	d.cancelLibp2p(ErrConnClosed)
	if d.prefix != nil {
		d.prefix.closeLibp2p()
		return
	}
	d.drainOnce.Do(func() {
		c.ep.wgMu.RLock()
		if c.ep.stopped.Load() {
			c.ep.wgMu.RUnlock()
			return
		}
		c.ep.wg.Go(func() { drainClosedBidi(c.conn) })
		c.ep.wgMu.RUnlock()
	})
}

func drainClosedBidi(raw *quic.Conn) {
	ctx := raw.Context()
	for {
		s, err := raw.AcceptStream(ctx)
		if err != nil {
			return
		}
		resetBi(s, wire.Closing)
	}
}

type libp2pConn Conn

func (c *libp2pConn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	var (
		s   *quic.Stream
		err error
	)
	if c.dual.prefix != nil {
		s, err = c.dual.prefix.libStreams.pop(ctx)
	} else {
		bound, cleanup := ctxjoin.Join(ctx, c.dual.libp2pCtx)
		defer cleanup()
		s, err = c.conn.AcceptStream(bound)
	}
	if c.dual.libp2pCtx.Err() != nil {
		if err == nil {
			resetBi(s, wire.Closing)
		}
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	return s, err
}

func (c *libp2pConn) OpenStreamSync(ctx context.Context) (*quic.Stream, error) {
	bound, cleanup := ctxjoin.Join(ctx, c.dual.libp2pCtx)
	defer cleanup()
	s, err := c.conn.OpenStreamSync(bound)
	if c.dual.libp2pCtx.Err() != nil {
		if err == nil {
			resetBi(s, wire.Closing)
		}
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	return s, err
}

func (c *libp2pConn) CloseWithError(quic.ApplicationErrorCode, string) error {
	c.dual.closeLibp2p((*Conn)(c))
	return nil
}

func (c *libp2pConn) ConnectionState() quic.ConnectionState { return c.conn.ConnectionState() }
func (c *libp2pConn) Context() context.Context              { return c.dual.libp2pCtx }
func (c *libp2pConn) LocalAddr() net.Addr                   { return c.conn.LocalAddr() }
func (c *libp2pConn) RemoteAddr() net.Addr                  { return c.conn.RemoteAddr() }
