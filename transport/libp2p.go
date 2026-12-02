package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// maxStreamsPendingClassify is MAX_STREAMS_PENDING_CLASSIFY: the
// bidirectional streams classified at once on one prefix-classified dual-view
// connection.
const maxStreamsPendingClassify = 4

// multistreamFirstByte begins every multistream-select header: it is the
// length of "/multistream/1.0.0\n". No ethp2p stream header begins with it,
// because protocol 19 is reserved.
const multistreamFirstByte = 0x13

// Libp2pConn is the libp2p view of a QUIC connection on a shared endpoint.
// Legacy libp2p connections satisfy this interface directly via *quic.Conn;
// shared ethp2p_0 connections expose an asymmetric view whose CloseWithError
// ends only the libp2p side.
type Libp2pConn interface {
	AcceptStream(ctx context.Context) (*quic.Stream, error)
	OpenStreamSync(ctx context.Context) (*quic.Stream, error)
	CloseWithError(code quic.ApplicationErrorCode, reason string) error
	ConnectionState() quic.ConnectionState
	Context() context.Context
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
}

// Libp2pListener accepts inbound libp2p connections from a shared endpoint.
type Libp2pListener interface {
	Accept(ctx context.Context) (Libp2pConn, error)
	Close() error
	Addr() net.Addr
}

var (
	_ Libp2pListener = (*libp2pListener)(nil)
	_ Libp2pConn     = (*libp2pConn)(nil)
	_ Libp2pConn     = (*quic.Conn)(nil)
)

// libp2pState holds all endpoint-level libp2p listener/queue state; allocated
// only when [Endpoint.Libp2p] is wired.
type libp2pState struct {
	queue chan Libp2pConn
	// mu serializes offers with listener detachment during shutdown so no view
	// can be queued after detach drains queue.
	mu       sync.Mutex
	listener *libp2pListener
	done     chan struct{}
}

func newLibp2pState() *libp2pState {
	return &libp2pState{
		queue: make(chan Libp2pConn, maxConnsPendingDelivery),
		done:  make(chan struct{}),
	}
}

func (s *libp2pState) listen(ep *Endpoint) (Libp2pListener, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return nil, errAlreadyListening
	}
	s.listener = &libp2pListener{transport: ep, lib: s}
	return s.listener, nil
}

// offer hands a libp2p view, or a legacy libp2p-only connection, to s.queue.
// It closes the connection (or view) instead when libp2p has detached or
// s.queue is full.
func (s *libp2pState) offer(c Libp2pConn) {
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
	var queued []Libp2pConn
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
	classification StreamClassification
	libp2pCtx      context.Context
	cancelLibp2p   context.CancelCauseFunc
	biSem          chan struct{}
	libp2pStreams  *queue.Queue[*quic.Stream]
	ethp2pBidi     *queue.Queue[*quic.Stream]
	classifying    atomic.Int32
}

func newDualView(raw *quic.Conn, classification StreamClassification) *dualView {
	libp2pCtx, cancelLibp2p := context.WithCancelCause(raw.Context())
	d := &dualView{
		classification: classification,
		libp2pCtx:      libp2pCtx,
		cancelLibp2p:   cancelLibp2p,
	}
	if classification == ClassifyByPrefix {
		d.biSem = make(chan struct{}, maxStreamsPendingClassify)
		d.libp2pStreams = queue.New[*quic.Stream]()
		d.ethp2pBidi = queue.New[*quic.Stream]()
	}
	return d
}

func drainReset(q *queue.Queue[*quic.Stream]) {
	if q == nil {
		return
	}
	for _, s := range q.Close() {
		resetBi(s, wire.Closing)
	}
}

// closeQueues closes any allocated stream queues and resets undelivered streams.
func (d *dualView) closeQueues() {
	drainReset(d.libp2pStreams)
	drainReset(d.ethp2pBidi)
}

// drainBidi accepts bidirectional streams and classifies them as ethp2p or
// libp2p. It takes a biSem token before asking QUIC for the next stream, so
// streams beyond the bound stay in QUIC's accept queue.
func (d *dualView) drainBidi(c *Conn) {
	ctx := c.conn.Context()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case d.biSem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		accepted, err := c.conn.AcceptStream(ctx)
		if err != nil {
			<-d.biSem
			if ctx.Err() == nil && c.ctx.Err() == nil && c.ep.ctx.Err() == nil && !ConnectionClosed(err) && !errors.Is(err, quic.ErrTransportClosed) {
				slog.Warn("failed to accept stream", "err", err)
			}
			return
		}
		d.classifying.Add(1)
		c.ep.wg.Go(func() {
			defer func() {
				d.classifying.Add(-1)
				<-d.biSem
			}()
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
			// The send side stays open until the protocol ends it, so a queued
			// ethp2p bidi stream holds credit even after receiving FIN.
			targetCtx, targetQ := c.ctx, d.ethp2pBidi
			if libp2p {
				targetCtx, targetQ = d.libp2pCtx, d.libp2pStreams
			}
			if targetCtx.Err() != nil || !targetQ.Push(accepted) {
				resetBi(accepted, wire.Closing)
			}
		})
	}
}

// classifyBi peeks a bidirectional stream's header within timeout, leaving it
// unread, and reports whether it begins libp2p's multistream-select header (0x13)
// or is a valid ethp2p stream header.
func classifyBi(stream *quic.Stream, timeout time.Duration) (libp2p bool, err error) {
	if err := stream.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return false, err
	}
	defer func() {
		_ = stream.SetReadDeadline(time.Time{})
	}()
	var head [wire.MaxHeaderLen]byte
	for i := range wire.MaxHeaderLen {
		n, err := stream.Peek(head[:i+1])
		if i == 0 && n >= 1 && head[0] == multistreamFirstByte {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		_, hlen, parseErr := wire.ParseHeader(head[:i+1])
		if parseErr != nil {
			return false, parseErr
		}
		if hlen > 0 {
			return false, nil
		}
	}
	return false, errors.New("unreachable")
}

func peerReset(err error) bool {
	reset, ok := errors.AsType[*quic.StreamError](err)
	return ok && reset.Remote
}

// Libp2pTransport provides the libp2p view of a shared QUIC endpoint.
type Libp2pTransport struct{ endpoint *Endpoint }

// Listen returns the libp2p listener. Listening itself begins at
// Endpoint.Start, per the startup choreography. Subsequent calls fail, even
// after the returned listener is closed.
func (t *Libp2pTransport) Listen() (Libp2pListener, error) {
	if t.endpoint.stopped.Load() {
		return nil, ErrClosed
	}
	return t.endpoint.lib.listen(t.endpoint)
}

// PeerID returns the local identity, the same one [Endpoint.PeerID] reports.
func (t *Libp2pTransport) PeerID() identity.PeerID { return t.endpoint.PeerID() }

// Addr returns the local packet connection address, the same one [Endpoint.Addr] reports.
func (t *Libp2pTransport) Addr() net.Addr { return t.endpoint.Addr() }

// Dial opens a connection to addr using tlsConf and the endpoint's QUIC
// configuration. When [Endpoint.Ethp2p] is wired, Dial advertises both ethp2p_0
// and libp2p while preserving tlsConf.VerifyPeerCertificate; if ethp2p_0 is
// negotiated, an outbound ethp2p view is queued on the local endpoint and a
// shared Libp2pConn is returned.
func (t *Libp2pTransport) Dial(ctx context.Context, addr net.Addr, tlsConf *tls.Config) (Libp2pConn, error) {
	if tlsConf == nil {
		return nil, errNilTLSConfig
	}

	dialTLS := tlsConf.Clone()
	ethEnabled := t.endpoint.isWired(sideEthp2p)
	if ethEnabled {
		dialTLS.NextProtos = []string{AlpnEthp2p, AlpnLibp2p}
	}

	raw, release, err := t.endpoint.dialRaw(ctx, addr, dialTLS)
	if err != nil {
		return nil, err
	}
	defer release()

	switch alpn := raw.ConnectionState().TLS.NegotiatedProtocol; alpn {
	case AlpnLibp2p:
		return raw, nil
	case AlpnEthp2p:
		if !ethEnabled {
			_ = raw.CloseWithError(appFailure, "ethp2p not enabled")
			return nil, errors.New("ethp2p not enabled")
		}
		key, err := authenticate(raw.ConnectionState().TLS.PeerCertificates)
		if err != nil {
			_ = raw.CloseWithError(appFailure, "invalid identity")
			return nil, err
		}
		conn, ok := t.endpoint.attachEthp2p(raw, key.PeerID(), true, true, true)
		if !ok {
			return nil, &ConnClosedError{Code: wire.Unspecified}
		}
		return newLibp2pConn(conn), nil
	default:
		_ = raw.CloseWithError(appFailure, "unsupported negotiated protocol")
		return nil, fmt.Errorf("unsupported negotiated protocol %q", alpn)
	}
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
func (l *libp2pListener) Accept(ctx context.Context) (Libp2pConn, error) {
	t := l.transport
	for {
		select {
		case c := <-l.lib.queue:
			// The endpoint may have closed, or Close may have detached libp2p,
			// while this view was queued.
			if l.lib.detached() || t.ctx.Err() != nil {
				_ = c.CloseWithError(quic.ApplicationErrorCode(wire.Closing.Wire()), "listener closed")
				return nil, ErrClosed
			}
			// An ethp2p view close may have already terminated this connection
			// while it sat in the queue.
			if c.Context().Err() != nil {
				continue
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
}

// Addr returns the local address of the shared endpoint.
func (l *libp2pListener) Addr() net.Addr { return l.transport.raw.Conn.LocalAddr() }

// Close detaches libp2p and releases its queued views without stopping ethp2p.
func (l *libp2pListener) Close() error {
	l.lib.detach()
	return nil
}

// libp2pConn is the libp2p view of a split QUIC connection. Closing it stops
// pending and later libp2p accepts and opens, and resets streams routed to it,
// without closing the physical connection or the ethp2p view.
type libp2pConn Conn

func newLibp2pConn(c *Conn) Libp2pConn {
	return (*libp2pConn)(c)
}

func (c *libp2pConn) errOrClosed(err error) error {
	if c.dual.libp2pCtx.Err() != nil {
		return context.Cause(c.dual.libp2pCtx)
	}
	return err
}

func (c *libp2pConn) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	accept := c.conn.AcceptStream
	if c.dual.classification != ClassifyByDirection {
		accept = func(ctx context.Context) (*quic.Stream, error) {
			return popStream(ctx, c.dual.libp2pStreams, c.dual.libp2pCtx)
		}
	}
	return viewStreamOp(ctx, c.dual.libp2pCtx, c.errOrClosed, func(s *quic.Stream) { resetBi(s, wire.Closing) }, accept)
}

func (c *libp2pConn) OpenStreamSync(ctx context.Context) (*quic.Stream, error) {
	return viewStreamOp(ctx, c.dual.libp2pCtx, c.errOrClosed, func(s *quic.Stream) { resetBi(s, wire.Closing) }, c.conn.OpenStreamSync)
}

func (c *libp2pConn) CloseWithError(quic.ApplicationErrorCode, string) error {
	c.dual.cancelLibp2p(ErrConnClosed)
	drainReset(c.dual.libp2pStreams)
	return nil
}

func (c *libp2pConn) ConnectionState() quic.ConnectionState {
	return c.conn.ConnectionState()
}

func (c *libp2pConn) Context() context.Context { return c.dual.libp2pCtx }
func (c *libp2pConn) LocalAddr() net.Addr      { return c.conn.LocalAddr() }
func (c *libp2pConn) RemoteAddr() net.Addr     { return c.conn.RemoteAddr() }
