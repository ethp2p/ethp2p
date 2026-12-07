package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// defaultMaxDatagramSize fits safely inside RFC 9000's 1200-byte minimum QUIC
// packet (1200 - 25B max short header - 16B AEAD tag - 3B DATAGRAM frame header).
const defaultMaxDatagramSize = 1152

// Conn is the native ethp2p view of an authenticated QUIC connection.
type Conn struct {
	outbound    bool
	profile     Profile
	conn        *quic.Conn
	ep          *Endpoint
	ctx         context.Context
	cancel      context.CancelCauseFunc
	closeOnce   sync.Once
	closeErr    error
	dual        *dualView
	remote      identity.PeerID
	maxDatagram atomic.Int32
}

// RemotePeer returns the authenticated remote peer ID.
func (c *Conn) RemotePeer() identity.PeerID { return c.remote }

// Outbound reports whether this endpoint initiated the QUIC connection.
func (c *Conn) Outbound() bool { return c.outbound }

// Profile returns the negotiated ethp2p ALPN profile for this connection.
func (c *Conn) Profile() Profile { return c.profile }

// KeyExchange returns the key exchange mechanism negotiated by TLS.
func (c *Conn) KeyExchange() tls.CurveID { return c.conn.ConnectionState().TLS.CurveID }

// Context returns the connection context, cancelled with a [*ConnClosedError]
// on local close, endpoint shutdown, or remote stack close.
func (c *Conn) Context() context.Context { return c.ctx }

// LocalAddr returns the local UDP address of the QUIC connection.
func (c *Conn) LocalAddr() net.Addr { return c.conn.LocalAddr() }

// RemoteAddr returns the remote UDP address of the QUIC connection.
func (c *Conn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

// OpenUniStream opens a unidirectional stream, waiting for stream credit.
func (c *Conn) OpenUniStream(ctx context.Context) (*quic.SendStream, error) {
	s, err := c.conn.OpenUniStreamSync(ctx)
	return s, c.errOrView(err)
}

// AcceptUniStream accepts the next incoming unidirectional stream.
func (c *Conn) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	s, err := c.conn.AcceptUniStream(ctx)
	return s, c.errOrView(err)
}

// OpenStream opens a bidirectional ethp2p stream. Returns [ErrBidiDisabled] on
// [ProfileDirection] connections.
func (c *Conn) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if c.profile == ProfileDirection {
		return nil, ErrBidiDisabled
	}
	s, err := c.conn.OpenStreamSync(ctx)
	return s, c.errOrView(err)
}

// AcceptStream accepts the next incoming bidirectional ethp2p stream. Returns
// [ErrBidiDisabled] on [ProfileDirection] connections.
func (c *Conn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if c.profile == ProfileDirection {
		return nil, ErrBidiDisabled
	}
	if c.dual != nil && c.dual.prefix != nil {
		s, err := c.dual.prefix.ethBidi.pop(ctx)
		return s, c.errOrView(err)
	}
	s, err := c.conn.AcceptStream(ctx)
	return s, c.errOrView(err)
}

// SendDatagram sends an RFC 9221 QUIC datagram on the connection.
func (c *Conn) SendDatagram(b []byte) error {
	if c.ctx.Err() != nil {
		return context.Cause(c.ctx)
	}
	err := c.conn.SendDatagram(b)
	if err == nil {
		return nil
	}
	if dtl, ok := errors.AsType[*quic.DatagramTooLargeError](err); ok && dtl.MaxDatagramPayloadSize >= 0 {
		limit := int32(min(dtl.MaxDatagramPayloadSize, int64(defaultMaxDatagramSize)))
		for cur := c.maxDatagram.Load(); limit < cur && !c.maxDatagram.CompareAndSwap(cur, limit); cur = c.maxDatagram.Load() {
		}
		return err
	}
	return c.errOrView(err)
}

// ReceiveDatagram blocks until the next RFC 9221 QUIC datagram arrives.
func (c *Conn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	if c.ctx.Err() != nil {
		return nil, context.Cause(c.ctx)
	}
	b, err := c.conn.ReceiveDatagram(ctx)
	return b, c.errOrView(err)
}

// MaxDatagramSize returns the maximum QUIC datagram payload budget, or 0 if
// datagrams were not negotiated.
func (c *Conn) MaxDatagramSize() int {
	if st := c.conn.ConnectionState().SupportsDatagrams; !st.Local || !st.Remote {
		return 0
	}
	return int(c.maxDatagram.Load())
}

// ReleaseLibp2p publishes the held libp2p view of a dual connection once native
// admission succeeds. It is an idempotent no-op if pure, released, or closed.
func (c *Conn) ReleaseLibp2p() {
	if c.dual != nil {
		c.dual.release(c)
	}
}

// CloseWithCode closes the underlying physical QUIC connection carrying code,
// terminating both ethp2p and any coexisting libp2p view.
func (c *Conn) CloseWithCode(code wire.Code) error {
	c.closeOnce.Do(func() {
		if c.dual != nil {
			c.dual.cancelLibp2p(ErrConnClosed)
		}
		c.cancel(&ConnClosedError{Code: code})
		c.closeErr = c.conn.CloseWithError(quic.ApplicationErrorCode(code.Wire()), code.String())
	})
	return c.closeErr
}

// Traffic returns the cumulative QUIC bytes sent and received on this connection.
func (c *Conn) Traffic() (sent, received uint64) {
	s := c.conn.ConnectionStats()
	return s.BytesSent, s.BytesReceived
}

// Telemetry returns cumulative traffic and path-quality counters for this
// connection: bytes sent and received, smoothed RTT, and declared-lost packets.
// It is safe to call concurrently and after the connection closes.
func (c *Conn) Telemetry() (sent, received uint64, rtt time.Duration, packetsLost uint64) {
	s := c.conn.ConnectionStats()
	return s.BytesSent, s.BytesReceived, s.SmoothedRTT, s.PacketsLost
}

func (c *Conn) errOrView(err error) error {
	if err == nil {
		return nil
	}
	if c.ctx.Err() != nil {
		return context.Cause(c.ctx)
	}
	if c.ep.ctx.Err() != nil {
		return &ConnClosedError{Code: wire.Closing}
	}
	return ConnError(err)
}

func (c *Conn) startPrefix() {
	if c.dual != nil && c.dual.prefix != nil {
		c.ep.wg.Go(func() { c.dual.prefix.drainBidi(c) })
	}
}

func (e *Endpoint) registerConn(c *Conn) bool {
	e.connsMu.Lock()
	defer e.connsMu.Unlock()
	if e.stopped.Load() {
		return false
	}
	e.conns[c] = struct{}{}
	return true
}

func (e *Endpoint) unregisterConn(c *Conn) {
	e.connsMu.Lock()
	delete(e.conns, c)
	e.connsMu.Unlock()
}

func (e *Endpoint) cancelLiveConns() {
	e.connsMu.Lock()
	live := make([]*Conn, 0, len(e.conns))
	for c := range e.conns {
		live = append(live, c)
	}
	clear(e.conns)
	e.connsMu.Unlock()
	for _, c := range live {
		_ = c.CloseWithCode(wire.Closing)
	}
}

func newConn(raw *quic.Conn, ep *Endpoint, remote identity.PeerID, profile Profile, outbound, libEnabled, waitReady bool) *Conn {
	var dual *dualView
	if libEnabled {
		dual = newDualView(raw, profile, waitReady)
	}
	ethCtx, cancelRaw := context.WithCancelCause(context.Background())
	c := &Conn{outbound: outbound, profile: profile, conn: raw, ep: ep, ctx: ethCtx, dual: dual, remote: remote}
	var stopRaw atomic.Pointer[func() bool]
	cancelEth := func(cause error) {
		cancelRaw(cause)
		if fn := stopRaw.Swap(nil); fn != nil {
			(*fn)()
		}
		ep.unregisterConn(c)
		if dual != nil {
			dual.abort()
			if dual.prefix != nil {
				dual.prefix.closeAll()
			}
		}
	}
	c.cancel = cancelEth
	c.maxDatagram.Store(defaultMaxDatagramSize)
	if !ep.registerConn(c) {
		cancelEth(&ConnClosedError{Code: wire.Closing})
		_ = raw.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), wire.Closing.String())
		return c
	}
	stop := context.AfterFunc(raw.Context(), func() {
		if ep.ctx.Err() != nil {
			cancelEth(&ConnClosedError{Code: wire.Closing})
			return
		}
		cancelEth(ConnError(context.Cause(raw.Context())))
	})
	stopRaw.Store(&stop)
	if c.ctx.Err() != nil {
		if fn := stopRaw.Swap(nil); fn != nil {
			(*fn)()
		}
	}
	return c
}

func quicCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }

func resetBi(stream *quic.Stream, code wire.Code) {
	stream.CancelRead(quicCode(code))
	stream.CancelWrite(quicCode(code))
}
