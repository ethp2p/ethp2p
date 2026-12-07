package ethp2p

import (
	"cmp"
	"context"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Registration delivers admitted [Peer] handles for one registered protocol.
type Registration struct {
	stack       *Stack
	id          wire.Protocol
	requireBidi bool
	closed      bool // protected by stack.mu
	peers       *waitQueue[*Peer]
}

// Protocol returns the protocol ID of this registration.
func (r *Registration) Protocol() wire.Protocol { return r.id }

// AcceptPeer waits for the next admitted peer supporting this protocol.
func (r *Registration) AcceptPeer(ctx context.Context) (*Peer, error) {
	return r.peers.pop(ctx, r.stack.ctx, func() error {
		if r.stack.ctx.Err() != nil {
			return ErrStackClosed
		}
		return ErrRegistrationClosed
	})
}

// Close deactivates r so future HELLO exchanges stop advertising its protocol,
// unblocks any [Registration.AcceptPeer] callers, and stops existing protocol
// routes without closing the underlying physical connections. It is idempotent.
func (r *Registration) Close() error {
	s := r.stack
	s.mu.Lock()
	if r.closed {
		s.mu.Unlock()
		return nil
	}
	r.closed = true
	queued := r.peers.close()
	cause := wrapPeerCause(ErrRegistrationClosed)
	var uni []*quic.ReceiveStream
	var bidi []*quic.Stream
	for _, pc := range s.peers {
		if p, ok := pc.routes[r.id]; ok {
			u, b := p.closeRoute(cause)
			uni, bidi = append(uni, u...), append(bidi, b...)
		}
	}
	for _, p := range queued {
		u, b := p.closeRoute(cause)
		uni, bidi = append(uni, u...), append(bidi, b...)
	}
	s.mu.Unlock()
	resetQueuedStreams(uni, bidi, wire.Closing)
	return nil
}

// Peer is one protocol's scoped handle onto an admitted peer connection.
type Peer struct {
	pc     *peerConn
	proto  wire.Protocol
	header []byte
	ctx    context.Context
	cancel context.CancelCauseFunc
	uniQ   *waitQueue[*quic.ReceiveStream]
	bidiQ  *waitQueue[*quic.Stream]
	dgrams *waitQueue[[]byte]
}

const (
	maxQueuedUniStreams  = 256
	maxQueuedBidiStreams = 64
)

func newPeer(pc *peerConn, proto wire.Protocol) *Peer {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Peer{
		pc: pc, proto: proto, header: wire.AppendHeader(nil, proto),
		ctx: ctx, cancel: cancel,
		uniQ:   newWaitQueue[*quic.ReceiveStream](maxQueuedUniStreams),
		bidiQ:  newWaitQueue[*quic.Stream](maxQueuedBidiStreams),
		dgrams: newWaitQueue[[]byte](datagramRingSize),
	}
}

// ID returns the remote peer's authenticated identity.
func (p *Peer) ID() identity.PeerID { return p.pc.peerID }

// ConnID returns the local connection identifier for this peer attachment.
func (p *Peer) ConnID() ConnID { return p.pc.id }

// Record returns the peer's verified ENR from HELLO, or nil if none was sent.
func (p *Peer) Record() *enr.Record { return p.pc.record }

// Context returns a context cancelled when [Peer.Stop] or connection close runs.
func (p *Peer) Context() context.Context { return p.ctx }

// OpenUniStream opens a unidirectional stream to p and writes the protocol header.
func (p *Peer) OpenUniStream(ctx context.Context) (*quic.SendStream, error) {
	return p.openWithHeader(ctx, p.pc.conn.OpenUniStream, func(s *quic.SendStream, code wire.Code) {
		s.CancelWrite(quicCode(code))
	})
}

// AcceptUniStream accepts the next incoming unidirectional stream for this protocol.
func (p *Peer) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	return p.uniQ.pop(ctx, p.ctx, p.closedErr)
}

// OpenStream opens a bidirectional stream to p and writes the protocol header.
func (p *Peer) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if p.ctx.Err() != nil {
		return nil, p.closedErr()
	}
	if p.pc.conn.Profile() == transport.ProfileDirection {
		return nil, transport.ErrBidiDisabled
	}
	return p.openWithHeader(ctx, p.pc.conn.OpenStream, resetBi)
}

// AcceptStream accepts the next incoming bidirectional stream for this protocol.
func (p *Peer) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if p.ctx.Err() != nil {
		return nil, p.closedErr()
	}
	if p.pc.conn.Profile() == transport.ProfileDirection {
		return nil, transport.ErrBidiDisabled
	}
	return p.bidiQ.pop(ctx, p.ctx, p.closedErr)
}

// Stop closes this protocol's local route and resets any queued streams without
// ever closing the underlying physical QUIC connection.
func (p *Peer) Stop() {
	uni, bidi := p.closeRoute(ErrPeerClosed)
	resetQueuedStreams(uni, bidi, wire.Closing)
}

func (p *Peer) closeRoute(cause error) ([]*quic.ReceiveStream, []*quic.Stream) {
	p.cancel(cause)
	uni, bidi := p.uniQ.close(), p.bidiQ.close()
	p.dgrams.close()
	return uni, bidi
}

func (p *Peer) closedErr() error { return cmp.Or(context.Cause(p.ctx), ErrPeerClosed) }

func (p *Peer) streamErr(ctx context.Context, err error) error {
	if p.ctx.Err() != nil {
		return p.closedErr()
	}
	if p.pc.conn.Context().Err() != nil {
		if cause := context.Cause(p.pc.conn.Context()); cause != nil {
			return wrapPeerCause(cause)
		}
		return ErrPeerClosed
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

type deadlineWriter interface {
	Write([]byte) (int, error)
	SetWriteDeadline(time.Time) error
}

func (p *Peer) openWithHeader[S deadlineWriter](
	ctx context.Context,
	openFn func(context.Context) (S, error),
	abortFn func(S, wire.Code),
) (S, error) {
	var zero S
	bound, cleanup := ctxjoin.Join(ctx, p.ctx)
	defer cleanup()

	s, err := openFn(bound)
	if err != nil {
		return zero, p.streamErr(ctx, err)
	}
	err = withDeadlineCancel(bound, s.SetWriteDeadline, func() error {
		_, werr := s.Write(p.header)
		return werr
	})
	if err == nil {
		err = s.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		abortFn(s, wire.TimeoutOr(err, wire.Closing))
		return zero, p.streamErr(ctx, err)
	}
	if p.ctx.Err() != nil {
		abortFn(s, wire.Closing)
		return zero, p.closedErr()
	}
	return s, nil
}

// waitQueue is a non-blocking-push FIFO queue. When limit > 0 it enforces a
// fixed capacity by dropping newly arriving items and counting drops.
type waitQueue[T any] struct {
	mu      sync.Mutex
	items   []T
	limit   int
	dropped uint64
	closed  bool
	wake    chan struct{}
}

func newWaitQueue[T any](limit int) *waitQueue[T] {
	return &waitQueue[T]{limit: limit, wake: make(chan struct{}, 1)}
}

func (q *waitQueue[T]) signalLocked() {
	if !q.closed && len(q.items) > 0 {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

func (q *waitQueue[T]) push(v T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	if q.limit > 0 && len(q.items) >= q.limit {
		q.dropped++
		return false
	}
	q.items = append(q.items, v)
	q.signalLocked()
	return true
}

func (q *waitQueue[T]) pop(ctx, ownerCtx context.Context, closedErr func() error) (T, error) {
	var zero T
	for {
		q.mu.Lock()
		if ownerCtx.Err() != nil {
			q.mu.Unlock()
			return zero, closedErr()
		}
		if len(q.items) > 0 {
			if ctx.Err() != nil {
				q.signalLocked()
				q.mu.Unlock()
				return zero, ctx.Err()
			}
			v := q.items[0]
			q.items[0] = zero
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			} else {
				q.signalLocked()
			}
			q.mu.Unlock()
			return v, nil
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return zero, closedErr()
		}
		select {
		case <-q.wake:
		case <-ownerCtx.Done():
			return zero, closedErr()
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
}

func (q *waitQueue[T]) removeFunc(match func(T) bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero T
	for i, item := range q.items {
		if match(item) {
			copy(q.items[i:], q.items[i+1:])
			q.items[len(q.items)-1] = zero
			q.items = q.items[:len(q.items)-1]
			if len(q.items) == 0 {
				q.items = nil
			}
			return true
		}
	}
	return false
}

func (q *waitQueue[T]) close() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	items := q.items
	q.items = nil
	close(q.wake)
	return items
}

func (q *waitQueue[T]) droppedCount() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}
