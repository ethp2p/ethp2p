package ethp2p

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// CancelRead aborts the receive side of s with code.
func CancelRead(s interface{ CancelRead(quic.StreamErrorCode) }, code wire.Code) {
	s.CancelRead(quic.StreamErrorCode(code.Wire()))
}

// CancelWrite aborts the send side of s with code.
func CancelWrite(s interface{ CancelWrite(quic.StreamErrorCode) }, code wire.Code) {
	s.CancelWrite(quic.StreamErrorCode(code.Wire()))
}

// ResetCode extracts the wire code from a QUIC stream reset error.
func ResetCode(err error) (wire.Code, bool) {
	se, ok := errors.AsType[*quic.StreamError](err)
	if !ok {
		return wire.Unspecified, false
	}
	return wire.ParseCode(uint64(se.ErrorCode)), true
}

func cancelBidi(s *quic.Stream, code wire.Code) {
	CancelRead(s, code)
	CancelWrite(s, code)
}

func resetStreams(uni []*quic.ReceiveStream, bidi []*quic.Stream, code wire.Code) {
	for _, s := range uni {
		CancelRead(s, code)
	}
	for _, s := range bidi {
		cancelBidi(s, code)
	}
}

// Registration is Level 2 of the three-level Go stdlib Accept model ([Stack] ->
// [Registration] -> [Peer]), analogous to net.Listener for one protocol's
// shared peers. Calling [Stack.Register] ties HELLO advertisement directly to
// the consumer serving that protocol.
type Registration struct {
	id    wire.Protocol
	peers *queue.Queue[*Peer]
}

// Protocol returns the registered protocol number.
func (r *Registration) Protocol() wire.Protocol { return r.id }

// Register declares protocol id on the stack before [Stack.Start]. id must not
// be the control protocol, the reserved protocol (19), or one already
// registered. Invalid registrations leave the stack unchanged.
func (s *Stack) Register(id wire.Protocol) (*Registration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateStarted:
		return nil, errors.New("stack registration is closed")
	case stateClosed:
		return nil, ErrStackClosed
	}
	if id == control.ControlProtocol || id == wire.ReservedProtocol {
		return nil, fmt.Errorf("protocol %d cannot be registered", id)
	}
	if len(s.registrations) == control.MaxProtocols {
		return nil, fmt.Errorf("too many protocols: limit %d", control.MaxProtocols)
	}
	for _, protocol := range s.registrations {
		if protocol.id == id {
			return nil, fmt.Errorf("protocol %d already registered", id)
		}
	}
	reg := &Registration{
		id:    id,
		peers: queue.New[*Peer](),
	}
	s.registrations = append(s.registrations, reg)
	return reg, nil
}

// AcceptPeer blocks until the next connection sharing this protocol is
// admitted, returning its [*Peer] handle (Level 3). Peers whose connections
// closed before acceptance are skipped automatically. Returns [ErrStackClosed]
// after [Stack.Close], or ctx.Err() if ctx ends first.
func (r *Registration) AcceptPeer(ctx context.Context) (*Peer, error) {
	for {
		peer, ok, err := r.peers.Pop(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrStackClosed
		}
		if peer.ctx.Err() != nil {
			continue
		}
		return peer, nil
	}
}

// sharedWith reports whether the protocol's number is in the peer's protocols,
// which ReadHello validated as strictly ascending.
func (r *Registration) sharedWith(protocols []wire.Protocol) bool {
	_, found := slices.BinarySearch(protocols, r.id)
	return found
}

// Peer is Level 3 of the three-level Go stdlib Accept model ([Stack] ->
// [Registration] -> [Peer]), analogous to quic.Conn scoped to one protocol and
// one connection. A replacement connection yields a new *Peer after the old
// handle's Context ends.
type Peer struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	id        identity.PeerID
	pc        *peerConn
	protocol  *Registration
	conn      *transport.Conn
	uniQ      *queue.Queue[*quic.ReceiveStream]
	bidiQ     *queue.Queue[*quic.Stream]
	closeOnce sync.Once
}

// ID returns the authenticated remote identity.
func (p *Peer) ID() identity.PeerID { return p.id }

// Record returns the highest-sequence record learned from HELLO or Dial, or
// nil when absent. Later Dial calls may update it.
func (p *Peer) Record() *enr.Record { return p.pc.record.Load() }

// Context ends when this handle ends, carrying a [*transport.ConnClosedError]
// (or local close code) as its cause.
func (p *Peer) Context() context.Context { return p.ctx }

func acceptPeerStream[S any](
	ctx context.Context,
	p *Peer,
	q *queue.Queue[S],
	cancel func(S),
) (S, error) {
	var zero S
	if p.ctx.Err() != nil {
		return zero, context.Cause(p.ctx)
	}
	bound, cleanup := joinContext(ctx, p.ctx)
	defer cleanup()
	s, ok, err := q.Pop(bound)
	if err != nil {
		if p.ctx.Err() != nil {
			return zero, context.Cause(p.ctx)
		}
		return zero, err
	}
	if !ok {
		return zero, context.Cause(p.ctx)
	}
	if p.ctx.Err() != nil {
		cancel(s)
		return zero, context.Cause(p.ctx)
	}
	return s, nil
}

// AcceptUniStream blocks until the next inbound unidirectional stream routed to
// this protocol is available, the handle closes (returning its close cause,
// e.g. [*transport.ConnClosedError]), or ctx ends.
func (p *Peer) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error) {
	return acceptPeerStream(ctx, p, p.uniQ, func(s *quic.ReceiveStream) {
		CancelRead(s, wire.Closing)
	})
}

// AcceptStream blocks until the next inbound bidirectional stream routed to
// this protocol is available, the handle closes (returning its close cause,
// e.g. [*transport.ConnClosedError]), or ctx ends. Returns
// [transport.ErrBidiDisabled] when direction-partitioned dual mode is active.
func (p *Peer) AcceptStream(ctx context.Context) (*quic.Stream, error) {
	if !p.conn.BidiEnabled() {
		return nil, transport.ErrBidiDisabled
	}
	return acceptPeerStream(ctx, p, p.bidiQ, func(s *quic.Stream) {
		cancelBidi(s, wire.Closing)
	})
}

type headerWritableStream interface {
	io.Writer
	SetWriteDeadline(time.Time) error
}

func openPeerStream[S headerWritableStream](
	ctx context.Context,
	p *Peer,
	open func(context.Context) (S, error),
	cancel func(S, wire.Code),
) (S, error) {
	var zero S
	if p.ctx.Err() != nil {
		return zero, context.Cause(p.ctx)
	}
	bound, cleanup := joinContext(ctx, p.ctx)
	defer cleanup()
	raw, err := open(bound)
	if err != nil {
		if p.ctx.Err() != nil {
			return zero, context.Cause(p.ctx)
		}
		return zero, err
	}
	err = p.writeStreamHeader(bound, raw.SetWriteDeadline, func(c wire.Code) { cancel(raw, c) }, raw)
	if err != nil {
		return zero, err
	}
	return raw, nil
}

// OpenUniStream opens a unidirectional stream for the handle's protocol and
// writes its stream header. On success, the caller owns the stream and must
// close or cancel it with [CancelWrite].
func (p *Peer) OpenUniStream(ctx context.Context) (*quic.SendStream, error) {
	return openPeerStream(ctx, p, p.conn.OpenUniStream, func(s *quic.SendStream, c wire.Code) { CancelWrite(s, c) })
}

// OpenStream opens a bidirectional stream like OpenUniStream. On success, the
// caller owns the stream and must close or cancel each side. Returns
// [transport.ErrBidiDisabled] when direction-partitioned dual mode is active.
func (p *Peer) OpenStream(ctx context.Context) (*quic.Stream, error) {
	if !p.conn.BidiEnabled() {
		return nil, transport.ErrBidiDisabled
	}
	return openPeerStream(ctx, p, p.conn.OpenStream, cancelBidi)
}

func (p *Peer) writeStreamHeader(
	bound context.Context,
	setDeadline func(time.Time) error,
	cancelStream func(wire.Code),
	w io.Writer,
) error {
	err := streamio.Do(bound, 0, setDeadline, func(cause error) {
		cancelStream(wire.TimeoutOr(cause, wire.Unspecified))
	}, func() error {
		return wire.WriteHeader(w, p.protocol.id)
	})
	if err != nil {
		if bound.Err() == nil {
			cancelStream(wire.TimeoutOr(err, wire.Unspecified))
		}
		if p.ctx.Err() != nil {
			return context.Cause(p.ctx)
		}
		return err
	}
	if p.ctx.Err() != nil {
		cancelStream(wire.Unspecified)
		return context.Cause(p.ctx)
	}
	return nil
}

func (p *Peer) closeState(code wire.Code, remote bool) (ran bool, uni []*quic.ReceiveStream, bidi []*quic.Stream) {
	p.closeOnce.Do(func() {
		ran = true
		p.cancel(&transport.ConnClosedError{Code: code, Remote: remote})
		uni = p.uniQ.Close()
		bidi = p.bidiQ.Close()
	})
	return ran, uni, bidi
}

// Close ends this handle: queued streams are reset with
// wire.UnsupportedProtocol, its context ends with code, and other protocols
// keep using the connection. When no protocol holds the connection, the stack
// closes it with wire.NoSharedProtocols. Idempotent.
func (p *Peer) Close(code wire.Code) {
	ran, uni, bidi := p.closeState(code, false)
	if !ran {
		return
	}
	resetStreams(uni, bidi, wire.UnsupportedProtocol)
	if p.pc.active.Add(-1) == 0 {
		p.pc.stack.evictAndTeardown(p.pc, wire.NoSharedProtocols, false)
	}
}
