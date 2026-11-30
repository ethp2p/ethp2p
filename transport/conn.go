package transport

import (
	"context"
	"sync"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Conn is the ethp2p view of an authenticated QUIC connection, mirroring
// quic.Conn's blocking AcceptStream / AcceptUniStream / OpenStream /
// OpenUniStream / Context idiom.
//
// In pure-ethp2p mode (when [Endpoint.Libp2p] was not wired before Start),
// AcceptStream and AcceptUniStream delegate straight to the underlying
// *quic.Conn with zero intermediate queues or dispatcher goroutines.
//
// In dual-view mode (when [Endpoint.Libp2p] was wired), dual holds the
// bidirectional classifier and per-view queues defined in libp2p.go. A Conn can
// be used concurrently by multiple goroutines.
type Conn struct {
	outbound  bool
	conn      *quic.Conn
	ep        *Endpoint
	ctx       context.Context
	cancel    context.CancelCauseFunc
	closeOnce sync.Once // serializes local close in pure-ethp2p mode
	dual      *dualView // non-nil iff Endpoint.Libp2p was wired
	remote    identity.PeerID
}

// RemotePeerID returns the identity authenticated for the remote endpoint.
func (c *Conn) RemotePeerID() identity.PeerID { return c.remote }

// Outbound reports whether this endpoint dialed the connection.
func (c *Conn) Outbound() bool { return c.outbound }

// Context returns the view's context, cancelled with a [*ConnClosedError] (for
// local view release, endpoint shutdown, or remote stack close) or the raw
// QUIC close cause when the physical connection ends for another reason.
func (c *Conn) Context() context.Context { return c.ctx }

func (c *Conn) errOrView(err error) error {
	if c.ctx.Err() != nil {
		return context.Cause(c.ctx)
	}
	if c.ep.ctx.Err() != nil {
		return &ConnClosedError{Code: wire.Closing}
	}
	return ethp2pError(err)
}

// OpenStream opens a bidirectional stream, waiting for stream credit until ctx
// or the view ends. The caller writes the stream header.
func (c *Conn) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if c.ctx.Err() != nil {
		return nil, context.Cause(c.ctx)
	}
	bound, cleanup := joinContext(ctx, c.ctx)
	defer cleanup()
	s, err := c.conn.OpenStreamSync(bound)
	if err != nil {
		return nil, c.errOrView(err)
	}
	return s, nil
}

// OpenUniStream opens a unidirectional stream, waiting for stream credit until
// ctx or the view ends. The caller writes the stream header.
func (c *Conn) OpenUniStream(ctx context.Context) (*quic.SendStream, error) {
	if c.ctx.Err() != nil {
		return nil, context.Cause(c.ctx)
	}
	bound, cleanup := joinContext(ctx, c.ctx)
	defer cleanup()
	s, err := c.conn.OpenUniStreamSync(bound)
	if err != nil {
		return nil, c.errOrView(err)
	}
	return s, nil
}

// AcceptStream blocks until the next incoming bidirectional ethp2p stream is
// available, the view closes (returning its [*ConnClosedError] / close cause),
// or ctx ends (returning ctx.Err()). The returned stream is unread.
func (c *Conn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if c.ctx.Err() != nil {
		return nil, context.Cause(c.ctx)
	}
	bound, cleanup := joinContext(ctx, c.ctx)
	defer cleanup()

	var (
		s   *quic.Stream
		err error
	)
	if c.dual == nil {
		s, err = c.conn.AcceptStream(bound)
	} else {
		var ok bool
		s, ok, err = c.dual.ethp2pBidi.Pop(bound)
		if err == nil && !ok {
			return nil, context.Cause(c.ctx)
		}
	}
	if err != nil {
		return nil, c.errOrView(err)
	}
	if c.ctx.Err() != nil {
		resetBi(s, wire.Closing)
		return nil, context.Cause(c.ctx)
	}
	return s, nil
}

// AcceptUniStream blocks until the next incoming unidirectional stream is
// available (in QUIC stream ID order), the view closes, or ctx ends. The
// returned stream is unread; the peer's first unidirectional stream is its
// control stream.
func (c *Conn) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	if c.ctx.Err() != nil {
		return nil, context.Cause(c.ctx)
	}
	bound, cleanup := joinContext(ctx, c.ctx)
	defer cleanup()

	s, err := c.conn.AcceptUniStream(bound)
	if err != nil {
		return nil, c.errOrView(err)
	}
	if c.ctx.Err() != nil {
		s.CancelRead(quicCode(wire.Closing))
		return nil, context.Cause(c.ctx)
	}
	return s, nil
}

// Close releases the view with Closing.
func (c *Conn) Close() { c.CloseWithCode(wire.Closing) }

// CloseWithCode releases the view: queued streams are reset with Closing, and
// once the libp2p view is also released (or immediately in pure-ethp2p mode)
// the connection closes with code. It sends no GOAWAY. The first closure cause
// wins; later calls are no-ops.
func (c *Conn) CloseWithCode(code wire.Code) {
	if c.dual != nil {
		c.dual.closeSide(c, sideEthp2p, quic.ApplicationErrorCode(code.Wire()), code.String(), func() {
			c.cancel(&ConnClosedError{Code: code})
		})
		return
	}
	c.closeOnce.Do(func() {
		c.cancel(&ConnClosedError{Code: code})
		_ = c.conn.CloseWithError(quic.ApplicationErrorCode(code.Wire()), code.String())
	})
}

// ConnectionStats returns the bytes sent and received on the whole QUIC
// connection, libp2p traffic included.
func (c *Conn) ConnectionStats() (uint64, uint64) {
	s := c.conn.ConnectionStats()
	return s.BytesSent, s.BytesReceived
}

func newConn(raw *quic.Conn, ep *Endpoint, remote identity.PeerID, libEnabled bool) *Conn {
	ethp2pCtx, cancelEthp2pRaw := context.WithCancelCause(context.Background())
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	var stopEp, stopRaw func() bool
	cancelEthp2p := func(cause error) {
		stopOnce.Do(func() {
			cancelEthp2pRaw(cause)
			<-stopCh
			stopEp()
			stopRaw()
		})
	}
	stopEp = context.AfterFunc(ep.ctx, func() { cancelEthp2p(&ConnClosedError{Code: wire.Closing}) })
	stopRaw = context.AfterFunc(raw.Context(), func() {
		if ep.ctx.Err() != nil {
			cancelEthp2p(&ConnClosedError{Code: wire.Closing})
			return
		}
		cancelEthp2p(ethp2pError(context.Cause(raw.Context())))
	})
	close(stopCh)

	sc := &Conn{
		conn:   raw,
		ep:     ep,
		ctx:    ethp2pCtx,
		cancel: cancelEthp2p,
		remote: remote,
	}
	if libEnabled {
		sc.dual = newDualView(raw)
	}
	return sc
}

// startDispatchers starts the bidirectional stream classifier in dual-view mode.
func (c *Conn) startDispatchers() {
	if c.dual != nil {
		c.ep.wg.Go(func() { c.dual.drainBidi(c) })
	}
}

// joinContext bounds a caller's wait by bound - a view's context, or the
// endpoint's - without losing the caller's deadline or cancellation. The
// returned cleanup stops the callback.
func joinContext(ctx, bound context.Context) (context.Context, func()) {
	joined, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(bound, func() { cancel(context.Cause(bound)) })
	if bound.Err() != nil {
		cancel(context.Cause(bound))
	}
	return joined, func() { stop(); cancel(nil) }
}

func quicCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }

func resetBi(stream *quic.Stream, code wire.Code) {
	stream.CancelRead(quicCode(code))
	stream.CancelWrite(quicCode(code))
}
