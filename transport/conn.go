package transport

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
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
// In dual-view mode (when [Endpoint.Libp2p] was wired), a single bidirectional
// classifier routes 0x13 streams to libp2p and ethp2p streams into a
// credit-bounded FIFO read by AcceptStream, while AcceptUniStream still
// delegates straight to *quic.Conn (because libp2p never opens unidirectional
// streams). A Conn can be used concurrently by multiple goroutines.
type Conn struct {
	outbound   bool
	libEnabled bool
	conn       *quic.Conn
	ep         *Endpoint
	biSem      chan struct{}
	// Each view's context ends when that view closes, the endpoint shuts
	// down, or the underlying QUIC connection closes.
	libp2pCtx    context.Context
	cancelLibp2p context.CancelCauseFunc
	ethp2pCtx    context.Context
	cancelEthp2p context.CancelCauseFunc

	// Delivery queues for incoming bidirectional streams in dual-view mode.
	// Streams wait unread, each holding its QUIC credit. Nil in pure-ethp2p mode.
	libp2pStreams *queue.Queue[*quic.Stream]
	ethp2pBidi    *queue.Queue[*quic.Stream]

	// closed is a bitfield of released views. When !libEnabled, sideLibp2p is
	// pre-marked so sideEthp2p is always the last view.
	closed atomic.Uint32

	remote identity.PeerID
}

// RemotePeerID returns the identity authenticated for the remote endpoint.
func (c *Conn) RemotePeerID() identity.PeerID { return c.remote }

// Outbound reports whether this endpoint dialed the connection.
func (c *Conn) Outbound() bool { return c.outbound }

// Context returns the view's context, cancelled with a [*ConnClosedError] (for
// local view release, endpoint shutdown, or remote stack close) or the raw
// QUIC close cause when the physical connection ends for another reason.
func (c *Conn) Context() context.Context { return c.ethp2pCtx }

func (c *Conn) errOrView(err error) error {
	if c.ethp2pCtx.Err() != nil {
		return context.Cause(c.ethp2pCtx)
	}
	if c.ep.ctx.Err() != nil {
		return &ConnClosedError{Code: wire.Closing}
	}
	return ethp2pError(err)
}

// OpenStream opens a bidirectional stream, waiting for stream credit until ctx
// or the view ends. The caller writes the stream header.
func (c *Conn) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if c.ethp2pCtx.Err() != nil {
		return nil, context.Cause(c.ethp2pCtx)
	}
	bound, cleanup := joinContext(ctx, c.ethp2pCtx)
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
	if c.ethp2pCtx.Err() != nil {
		return nil, context.Cause(c.ethp2pCtx)
	}
	bound, cleanup := joinContext(ctx, c.ethp2pCtx)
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
	if c.ethp2pCtx.Err() != nil {
		return nil, context.Cause(c.ethp2pCtx)
	}
	bound, cleanup := joinContext(ctx, c.ethp2pCtx)
	defer cleanup()

	if !c.libEnabled {
		s, err := c.conn.AcceptStream(bound)
		if err != nil {
			return nil, c.errOrView(err)
		}
		if c.ethp2pCtx.Err() != nil {
			resetBi(s, wire.Closing)
			return nil, context.Cause(c.ethp2pCtx)
		}
		return s, nil
	}

	s, ok, err := c.ethp2pBidi.Pop(bound)
	if err != nil {
		return nil, c.errOrView(err)
	}
	if !ok {
		return nil, context.Cause(c.ethp2pCtx)
	}
	if c.ethp2pCtx.Err() != nil {
		resetBi(s, wire.Closing)
		return nil, context.Cause(c.ethp2pCtx)
	}
	return s, nil
}

// AcceptUniStream blocks until the next incoming unidirectional stream is
// available (in QUIC stream ID order), the view closes, or ctx ends. The
// returned stream is unread; the peer's first unidirectional stream is its
// control stream.
func (c *Conn) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	if c.ethp2pCtx.Err() != nil {
		return nil, context.Cause(c.ethp2pCtx)
	}
	bound, cleanup := joinContext(ctx, c.ethp2pCtx)
	defer cleanup()

	s, err := c.conn.AcceptUniStream(bound)
	if err != nil {
		return nil, c.errOrView(err)
	}
	if c.ethp2pCtx.Err() != nil {
		s.CancelRead(quicCode(wire.Closing))
		return nil, context.Cause(c.ethp2pCtx)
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
	c.closeSide(sideEthp2p, quic.ApplicationErrorCode(code.Wire()), code.String(), func() {
		c.cancelEthp2p(&ConnClosedError{Code: code})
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
		conn:         raw,
		ep:           ep,
		libEnabled:   libEnabled,
		ethp2pCtx:    ethp2pCtx,
		cancelEthp2p: cancelEthp2p,
		remote:       remote,
	}
	if libEnabled {
		sc.libp2pCtx, sc.cancelLibp2p = context.WithCancelCause(raw.Context())
		sc.biSem = make(chan struct{}, maxStreamsPendingClassify)
		for range maxStreamsPendingClassify {
			sc.biSem <- struct{}{}
		}
		sc.libp2pStreams = queue.New[*quic.Stream]()
		sc.ethp2pBidi = queue.New[*quic.Stream]()
	} else {
		sc.closed.Store(uint32(sideLibp2p))
	}
	return sc
}

// startDispatchers starts the bidirectional stream classifier in dual-view
// mode. Unidirectional streams are never handled by libp2p, so AcceptUniStream
// reads straight from QUIC in both modes.
func (c *Conn) startDispatchers() {
	if c.libEnabled {
		c.ep.wg.Go(c.drainBidi)
	}
}

// claimRelease atomically marks want's view released. first reports that
// this call made the transition (and so owns the release work); last
// reports that both views are now released. It is the single release
// mechanism for both views: a concurrent releaser observes its bit
// already set and does nothing.
func (c *Conn) claimRelease(want side) (first, last bool) {
	prev := c.closed.Or(uint32(want))
	return prev&uint32(want) == 0,
		prev|uint32(want) == uint32(sideLibp2p|sideEthp2p)
}

// closeSide releases want's view. onFirst, if set, runs for the first
// releaser before the connection is closed (CloseWithCode records the
// view's cause there).
func (c *Conn) closeSide(want side, code quic.ApplicationErrorCode, reason string, onFirst func()) {
	first, last := c.claimRelease(want)
	if !first {
		return
	}
	if onFirst != nil {
		onFirst()
	}
	if want == sideLibp2p && c.cancelLibp2p != nil {
		c.cancelLibp2p(ErrConnClosed)
	}
	// Releasing the last view closes the connection before its queued streams
	// are reset, so the resets cannot hand the peer stream credit.
	if last {
		_ = c.conn.CloseWithError(code, reason)
	}
	switch want {
	case sideLibp2p:
		if c.libp2pStreams != nil {
			for _, s := range c.libp2pStreams.Close() {
				resetBi(s, wire.Closing)
			}
		}
	case sideEthp2p:
		if c.libEnabled {
			for _, s := range c.ethp2pBidi.Close() {
				resetBi(s, wire.Closing)
			}
			// If libp2p keeps the physical connection alive after ethp2p closes,
			// reject late incoming unidirectional streams with Closing so the
			// peer's sends do not stall unread on QUIC flow control.
			if !last && c.conn.Context().Err() == nil {
				c.ep.spawnIfOpen(c.rejectUniAfterClose)
			}
		}
	}
}

// rejectUniAfterClose drains and cancels late unidirectional streams after the
// ethp2p view closed while libp2p keeps the QUIC connection open.
func (c *Conn) rejectUniAfterClose() {
	ctx := c.conn.Context()
	for {
		s, err := c.conn.AcceptUniStream(ctx)
		if err != nil {
			return
		}
		s.CancelRead(quicCode(wire.Closing))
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

func (c *Conn) libp2p() quicreuse.QUICConn {
	return (*libp2pConn)(c)
}

// drainBidi accepts bidirectional streams and classifies them as ethp2p or
// libp2p. It takes a biSem token before asking QUIC for the next stream, so
// streams beyond the bound stay in QUIC's accept queue.
func (c *Conn) drainBidi() {
	ctx := c.conn.Context()
	for {
		select {
		case <-c.biSem:
		case <-ctx.Done():
			return
		}
		accepted, err := c.conn.AcceptStream(ctx)
		if err != nil {
			c.biSem <- struct{}{}
			if ctx.Err() == nil {
				slog.Warn("failed to accept stream", "err", err)
			}
			return
		}
		c.ep.wg.Go(func() {
			defer func() { c.biSem <- struct{}{} }()
			libp2p, err := classifyBi(accepted, c.ep.classifyTimeout)
			if err != nil {
				if ctx.Err() == nil {
					if peerReset(err) {
						accepted.CancelWrite(quicCode(wire.Unspecified))
					} else {
						resetBi(accepted, wire.TimeoutOr(err, wire.BadHeader))
					}
				}
				return
			}
			if !libp2p {
				if c.ethp2pCtx.Err() != nil {
					resetBi(accepted, wire.Closing)
					return
				}
				// The send side stays open until the protocol ends it, so a
				// queued bidi stream holds credit even after receiving FIN.
				if !c.ethp2pBidi.Push(accepted) {
					resetBi(accepted, wire.Closing)
				}
				return
			}
			if c.libp2pCtx.Err() != nil {
				resetBi(accepted, wire.Closing)
				return
			}
			if !c.libp2pStreams.Push(accepted) {
				resetBi(accepted, wire.Closing)
			}
		})
	}
}

// multistreamFirstByte begins every multistream-select header: it is the
// length of "/multistream/1.0.0\n". No ethp2p stream header begins with it,
// because protocol 19 is reserved.
const multistreamFirstByte = 0x13

// classifyBi peeks a bidirectional stream's first byte within timeout,
// leaving it unread, and reports whether it begins libp2p's
// multistream-select header.
func classifyBi(stream *quic.Stream, timeout time.Duration) (libp2p bool, err error) {
	if err := stream.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return false, err
	}
	defer func() {
		_ = stream.SetReadDeadline(time.Time{})
	}()
	var first [1]byte
	if _, err := stream.Peek(first[:]); err != nil {
		return false, err
	}
	return first[0] == multistreamFirstByte, nil
}

func peerReset(err error) bool {
	reset, ok := errors.AsType[*quic.StreamError](err)
	return ok && reset.Remote
}

func quicCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }

func resetBi(stream *quic.Stream, code wire.Code) {
	stream.CancelRead(quicCode(code))
	stream.CancelWrite(quicCode(code))
}
