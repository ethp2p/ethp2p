package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	"github.com/quic-go/quic-go"
)

// TODO: try to get rid of the libp2p import here.

// maxStreamsPendingClassify is MAX_STREAMS_PENDING_CLASSIFY: the
// bidirectional streams classified at once on one dual-view connection.
const maxStreamsPendingClassify = 4

// multistreamFirstByte begins every multistream-select header: it is the
// length of "/multistream/1.0.0\n". No ethp2p stream header begins with it,
// because protocol 19 is reserved.
const multistreamFirstByte = 0x13

var (
	_ quicreuse.QUICTransport = (*Libp2pTransport)(nil)
	_ quicreuse.QUICListener  = (*libp2pListener)(nil)
	_ quicreuse.QUICConn      = (*libp2pConn)(nil)
)

// libp2pState holds all endpoint-level libp2p listener/queue state; allocated
// only when [Endpoint.Libp2p] is wired.
type libp2pState struct {
	queue chan quicreuse.QUICConn
	// mu serializes offers with listener detachment during shutdown so no view
	// can be queued after detach drains queue.
	mu       sync.Mutex
	listener *libp2pListener
	done     chan struct{}
}

func newLibp2pState() *libp2pState {
	return &libp2pState{
		queue: make(chan quicreuse.QUICConn, maxConnsPendingDelivery),
		done:  make(chan struct{}),
	}
}

func (s *libp2pState) listen(ep *Endpoint) (quicreuse.QUICListener, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return nil, errAlreadyListening
	}
	s.listener = &libp2pListener{transport: ep, lib: s}
	return s.listener, nil
}

// offer hands a libp2p view, or a legacy libp2p-only connection, to s.queue.
// It closes the connection instead when libp2p has detached or s.queue is full.
func (s *libp2pState) offer(c quicreuse.QUICConn) {
	s.mu.Lock()
	queued, code, reason := false, appNoError, "unclaimed"
	if !s.detached() {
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

// detach stops delivery to libp2p and releases the views it never accepted.
// It is idempotent and leaves ethp2p running.
func (s *libp2pState) detach() {
	s.mu.Lock()
	if s.detached() {
		s.mu.Unlock()
		return
	}
	close(s.done)
	var queued []quicreuse.QUICConn
drain:
	for {
		select {
		case c := <-s.queue:
			queued = append(queued, c)
		default:
			break drain
		}
	}
	s.mu.Unlock()
	for _, c := range queued {
		_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
	}
}

func (s *libp2pState) detached() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// dualView holds split-connection state when [Endpoint.Libp2p] is wired.
type dualView struct {
	libp2pCtx     context.Context
	cancelLibp2p  context.CancelCauseFunc
	biSem         chan struct{}
	libp2pStreams *queue.Queue[*quic.Stream]
	ethp2pBidi    *queue.Queue[*quic.Stream]
	closed        atomic.Uint32 // bitfield of released sides
}

func newDualView(raw *quic.Conn) *dualView {
	libp2pCtx, cancelLibp2p := context.WithCancelCause(raw.Context())
	return &dualView{
		libp2pCtx:     libp2pCtx,
		cancelLibp2p:  cancelLibp2p,
		biSem:         make(chan struct{}, maxStreamsPendingClassify),
		libp2pStreams: queue.New[*quic.Stream](),
		ethp2pBidi:    queue.New[*quic.Stream](),
	}
}

func (d *dualView) claimRelease(want side) (first, last bool) {
	prev := d.closed.Or(uint32(want))
	return prev&uint32(want) == 0,
		prev|uint32(want) == uint32(sideLibp2p|sideEthp2p)
}

func (d *dualView) closeSide(c *Conn, want side, code quic.ApplicationErrorCode, reason string, onFirst func()) {
	first, last := d.claimRelease(want)
	if !first {
		return
	}
	if onFirst != nil {
		onFirst()
	}
	if want == sideLibp2p {
		d.cancelLibp2p(ErrConnClosed)
	}
	// Releasing the last view closes the connection before its queued streams
	// are reset, so the resets cannot hand the peer stream credit.
	if last {
		_ = c.conn.CloseWithError(code, reason)
	}
	switch want {
	case sideLibp2p:
		for _, s := range d.libp2pStreams.Close() {
			resetBi(s, wire.Closing)
		}
	case sideEthp2p:
		for _, s := range d.ethp2pBidi.Close() {
			resetBi(s, wire.Closing)
		}
		// If libp2p keeps the physical connection alive after ethp2p closes,
		// reject late incoming unidirectional streams with Closing so the
		// peer's sends do not stall unread on QUIC flow control.
		if !last && c.conn.Context().Err() == nil {
			c.ep.spawnIfOpen(func() { rejectUniAfterClose(c.conn) })
		}
	}
}

// rejectUniAfterClose drains and cancels late unidirectional streams after the
// ethp2p view closed while libp2p keeps the QUIC connection open.
func rejectUniAfterClose(raw *quic.Conn) {
	ctx := raw.Context()
	for {
		s, err := raw.AcceptUniStream(ctx)
		if err != nil {
			return
		}
		s.CancelRead(quicCode(wire.Closing))
	}
}

// drainBidi accepts bidirectional streams and classifies them as ethp2p or
// libp2p. It takes a biSem token before asking QUIC for the next stream, so
// streams beyond the bound stay in QUIC's accept queue.
func (d *dualView) drainBidi(c *Conn) {
	ctx := c.conn.Context()
	for {
		select {
		case d.biSem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		accepted, err := c.conn.AcceptStream(ctx)
		if err != nil {
			<-d.biSem
			if ctx.Err() == nil {
				slog.Warn("failed to accept stream", "err", err)
			}
			return
		}
		c.ep.wg.Go(func() {
			defer func() { <-d.biSem }()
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
				if c.ctx.Err() != nil {
					resetBi(accepted, wire.Closing)
					return
				}
				// The send side stays open until the protocol ends it, so a
				// queued bidi stream holds credit even after receiving FIN.
				if !d.ethp2pBidi.Push(accepted) {
					resetBi(accepted, wire.Closing)
				}
				return
			}
			if d.libp2pCtx.Err() != nil {
				resetBi(accepted, wire.Closing)
				return
			}
			if !d.libp2pStreams.Push(accepted) {
				resetBi(accepted, wire.Closing)
			}
		})
	}
}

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

// Libp2pTransport provides the libp2p view of a shared QUIC endpoint.
type Libp2pTransport struct{ endpoint *Endpoint }

// Listen returns the libp2p listener. Listening itself begins at
// Endpoint.Start, per the startup choreography. It ignores the
// supplied configurations. Subsequent calls fail, even after the returned
// listener is closed.
func (t *Libp2pTransport) Listen(_ *tls.Config, _ *quic.Config) (quicreuse.QUICListener, error) {
	if t.endpoint.stopped.Load() {
		return nil, ErrClosed
	}
	return t.endpoint.lib.listen(t.endpoint)
}

// Dial opens a libp2p-only connection using tlsConf. It ignores the supplied
// QUIC configuration. libp2p authenticates the peer using tlsConf.
func (t *Libp2pTransport) Dial(ctx context.Context, addr net.Addr, tlsConf *tls.Config, _ *quic.Config) (quicreuse.QUICConn, error) {
	bound, cleanup := joinContext(ctx, t.endpoint.ctx)
	defer cleanup()
	raw, err := t.endpoint.raw.Dial(bound, addr, tlsConf, t.endpoint.config.quicConfig())
	if err != nil {
		if t.endpoint.ctx.Err() != nil {
			return nil, ErrClosed
		}
		return nil, err
	}
	return raw, nil
}

// ReadNonQUICPacket reads the next non-QUIC packet from the shared endpoint.
func (t *Libp2pTransport) ReadNonQUICPacket(ctx context.Context, payload []byte) (int, net.Addr, error) {
	return t.endpoint.raw.ReadNonQUICPacket(ctx, payload)
}

// WriteTo sends a packet to addr through the shared endpoint.
func (t *Libp2pTransport) WriteTo(payload []byte, addr net.Addr) (int, error) {
	return t.endpoint.raw.WriteTo(payload, addr)
}

// Close is a no-op returning nil. The application owns endpoint shutdown;
// libp2p must not close the shared endpoint while ethp2p still uses it.
// Use [Endpoint.Close] to stop the endpoint.
func (*Libp2pTransport) Close() error { return nil }

// libp2pListener is the libp2p listener on the shared QUIC endpoint. There is at
// most one; closing it detaches libp2p without stopping the endpoint.
type libp2pListener struct {
	transport *Endpoint
	lib       *libp2pState
}

// Accept waits for a libp2p connection, including those dialed by Ethp2pTransport.
func (l *libp2pListener) Accept(ctx context.Context) (quicreuse.QUICConn, error) {
	t := l.transport
	select {
	case c := <-l.lib.queue:
		// The endpoint may have closed, or Close may have detached libp2p,
		// while this view was queued.
		closed := l.lib.detached() || t.ctx.Err() != nil
		if closed {
			_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
			return nil, ErrClosed
		}
		return c, nil
	case <-l.lib.done:
		return nil, ErrClosed
	case <-t.ctx.Done():
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Addr returns the local address of the shared endpoint.
func (l *libp2pListener) Addr() net.Addr { return l.transport.raw.Conn.LocalAddr() }

// Close detaches libp2p and releases its queued views without stopping ethp2p.
func (l *libp2pListener) Close() error {
	l.lib.detach()
	return nil
}

// libp2pConn is the libp2p view of a split QUIC connection. It receives only
// streams classified as libp2p while sharing outbound operations with the
// ethp2p view. Closing it stops pending and later accepts and opens, and
// resets streams routed to it; streams already handed out remain usable.
type libp2pConn Conn

func newLibp2pConn(c *Conn) quicreuse.QUICConn {
	return (*libp2pConn)(c)
}

func (c *libp2pConn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if err := c.dual.libp2pCtx.Err(); err != nil {
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	bound, cleanup := joinContext(ctx, c.dual.libp2pCtx)
	defer cleanup()
	stream, ok, err := c.dual.libp2pStreams.Pop(bound)
	if err != nil {
		if c.dual.libp2pCtx.Err() != nil {
			return nil, context.Cause(c.dual.libp2pCtx)
		}
		return nil, err
	}
	if !ok {
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	if c.dual.libp2pCtx.Err() != nil {
		resetBi(stream, wire.Closing)
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	return stream, nil
}

func (c *libp2pConn) OpenStreamSync(ctx context.Context) (*quic.Stream, error) {
	bound, cleanup := joinContext(ctx, c.dual.libp2pCtx)
	defer cleanup()
	stream, err := c.conn.OpenStreamSync(bound)
	if err != nil && c.dual.libp2pCtx.Err() != nil {
		return nil, context.Cause(c.dual.libp2pCtx)
	}
	return stream, err
}

func (c *libp2pConn) CloseWithError(code quic.ApplicationErrorCode, reason string) error {
	// Mark only; the raw connection closes once the ethp2p view closes too.
	c.dual.closeSide((*Conn)(c), sideLibp2p, code, reason, nil)
	return nil
}

func (c *libp2pConn) ConnectionState() quic.ConnectionState {
	state := c.conn.ConnectionState()
	state.TLS.NegotiatedProtocol = AlpnLibp2p
	return state
}

func (c *libp2pConn) Context() context.Context { return c.dual.libp2pCtx }
func (c *libp2pConn) LocalAddr() net.Addr      { return c.conn.LocalAddr() }
func (c *libp2pConn) RemoteAddr() net.Addr     { return c.conn.RemoteAddr() }
