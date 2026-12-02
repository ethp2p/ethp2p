package transport

import (
	"context"
	"sync"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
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
	closeOnce sync.Once // serializes local close
	dual      *dualView // non-nil iff Endpoint.Libp2p was wired
	remote    identity.PeerID
}

// RemotePeerID returns the identity authenticated for the remote endpoint.
func (c *Conn) RemotePeerID() identity.PeerID { return c.remote }

// Outbound reports whether this endpoint dialed the connection.
func (c *Conn) Outbound() bool { return c.outbound }

// BidiEnabled reports whether bidirectional ethp2p streams are enabled on this
// connection. It returns false when dual-view mode uses [ClassifyByDirection].
func (c *Conn) BidiEnabled() bool {
	return c.dual == nil || c.dual.classification == ClassifyByPrefix
}

// PreclassifiedBidi reports whether bidirectional streams on this connection
// are preclassified by an internal header-peeking dispatcher.
func (c *Conn) PreclassifiedBidi() bool {
	return c.dual != nil && c.dual.classification == ClassifyByPrefix
}

// PendingBidiReads reports how many bidirectional streams are currently
// awaiting header bytes during classification.
func (c *Conn) PendingBidiReads() int {
	if c.dual == nil {
		return 0
	}
	return int(c.dual.classifying.Load())
}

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
	return ConnError(err)
}

func viewStreamOp[S any](
	ctx, viewCtx context.Context,
	mapErr func(error) error,
	cancel func(S),
	op func(context.Context) (S, error),
) (S, error) {
	var zero S
	if viewCtx.Err() != nil {
		return zero, context.Cause(viewCtx)
	}
	bound, cleanup := joinContext(ctx, viewCtx)
	defer cleanup()

	s, err := op(bound)
	if err != nil {
		return zero, mapErr(err)
	}
	if viewCtx.Err() != nil {
		if cancel != nil {
			cancel(s)
		}
		return zero, context.Cause(viewCtx)
	}
	return s, nil
}

func popStream(ctx context.Context, q *queue.Queue[*quic.Stream], viewCtx context.Context) (*quic.Stream, error) {
	s, ok, err := q.Pop(ctx)
	if err == nil && !ok {
		return nil, context.Cause(viewCtx)
	}
	return s, err
}

// OpenStream opens a bidirectional stream, waiting for stream credit until ctx
// or the view ends. The caller writes the stream header. Returns [ErrBidiDisabled]
// in direction-partitioned dual mode.
func (c *Conn) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if !c.BidiEnabled() {
		return nil, ErrBidiDisabled
	}
	return viewStreamOp(ctx, c.ctx, c.errOrView, func(s *quic.Stream) { resetBi(s, wire.Closing) }, c.conn.OpenStreamSync)
}

// OpenUniStream opens a unidirectional stream, waiting for stream credit until
// ctx or the view ends. The caller writes the stream header.
func (c *Conn) OpenUniStream(ctx context.Context) (*quic.SendStream, error) {
	return viewStreamOp(ctx, c.ctx, c.errOrView, func(s *quic.SendStream) { s.CancelWrite(quicCode(wire.Closing)) }, c.conn.OpenUniStreamSync)
}

// AcceptStream blocks until the next incoming bidirectional ethp2p stream is
// available, the view closes (returning its [*ConnClosedError] / close cause),
// or ctx ends (returning ctx.Err()). The returned stream is unread. Returns
// [ErrBidiDisabled] in direction-partitioned dual mode.
func (c *Conn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if !c.BidiEnabled() {
		return nil, ErrBidiDisabled
	}
	accept := c.conn.AcceptStream
	if c.dual != nil {
		accept = func(ctx context.Context) (*quic.Stream, error) {
			return popStream(ctx, c.dual.ethp2pBidi, c.ctx)
		}
	}
	return viewStreamOp(ctx, c.ctx, c.errOrView, func(s *quic.Stream) { resetBi(s, wire.Closing) }, accept)
}

// AcceptUniStream blocks until the next incoming unidirectional stream is
// available (in QUIC stream ID order), the view closes, or ctx ends. The
// returned stream is unread; the peer's first unidirectional stream is its
// control stream.
func (c *Conn) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	return viewStreamOp(ctx, c.ctx, c.errOrView, func(s *quic.ReceiveStream) { s.CancelRead(quicCode(wire.Closing)) }, c.conn.AcceptUniStream)
}

// Close releases the view with Closing.
func (c *Conn) Close() { c.CloseWithCode(wire.Closing) }

// CloseWithCode closes the connection with code, cancelling both the ethp2p
// view and any coexisting libp2p view. Physical close happens before queued
// streams are reset so resets cannot grant stream credit. The first closure
// cause wins; later calls are no-ops.
func (c *Conn) CloseWithCode(code wire.Code) {
	c.closeOnce.Do(func() {
		c.cancel(&ConnClosedError{Code: code})
		if c.dual != nil {
			c.dual.cancelLibp2p(ErrConnClosed)
		}
		_ = c.conn.CloseWithError(quic.ApplicationErrorCode(code.Wire()), code.String())
		if c.dual != nil {
			c.dual.closeQueues()
		}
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
		cancelEthp2p(ConnError(context.Cause(raw.Context())))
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
		sc.dual = newDualView(raw, ep.config.streamClassification)
	}
	return sc
}

// startDispatchers starts the bidirectional stream classifier in prefix-classified
// dual-view mode.
func (c *Conn) startDispatchers() {
	if c.PreclassifiedBidi() {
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
